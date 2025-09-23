use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::canon::digest_value;
use crate::db::{
    CLOCK_SKEW_SECS, MAX_BLOB_REFS, MAX_ENVELOPE, MAX_EXPIRY_SECONDS, MAX_TTL_SECONDS,
    MIN_TTL_SECONDS,
};
use crate::error::{ApiError, ApiResult};
use crate::types::{BlobHash, EventId, OwnerKey, Timestamp};

/// Verified event — Clone so the async write transaction can own a copy.
#[derive(Clone)]
pub struct ParsedEvent {
    /// Claimed id, verified to equal the digest.
    pub id: EventId,
    pub owner: OwnerKey,
    pub collection: String,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
    pub labels: Vec<String>,
    /// Blob references, in client order; empty means none. Stored in
    /// `blob_refs` so a live event can keep its blobs alive until it expires.
    pub blobs: Vec<BlobHash>,
    /// The envelope as we persist and serve it: canonical plus `id` + `sig`.
    pub served_bytes: Vec<u8>,
    pub size: usize,
}

fn is_hex(s: &str) -> bool {
    !s.is_empty() && s.len().is_multiple_of(2) && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn valid_collection(s: &str) -> bool {
    (1..=32).contains(&s.len())
        && s.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'/' | b'_' | b'-')
        })
}

fn valid_label(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'.' | b'-' | b'+' | b'/')
        })
}

/// Full publish-time validation of one envelope:
/// shape → TTL window → canonical digest → id claim cross-check → sig verify.
/// The received body must be ≤ 100 KB; unknown extra fields are ignored and
/// not persisted (they were never digested).
pub fn parse_and_verify(body: &[u8], now: i64) -> ApiResult<ParsedEvent> {
    if body.len() > MAX_ENVELOPE {
        return Err(ApiError::too_large(format!(
            "event envelope exceeds 100 KB (got {} bytes)",
            body.len()
        )));
    }

    let v: Value = serde_json::from_slice(body)
        .map_err(|e| ApiError::bad_json(format!("envelope is not valid JSON: {e}")))?;
    let obj = v
        .as_object()
        .ok_or_else(|| ApiError::bad_json("envelope must be a JSON object"))?;

    // ---- decode fields -------------------------------------------------
    let id_claim = get_str(obj, "id").ok_or_else(|| ApiError::bad_sig("envelope has no id"))?;
    let id_claim = EventId::from_hex_lenient(id_claim)
        .map_err(|_| ApiError::bad_sig("id must be 64 hex characters"))?;
    let sig_hex = get_str(obj, "sig").ok_or_else(|| ApiError::bad_sig("envelope has no sig"))?;
    if !(sig_hex.len() == 128 && is_hex(sig_hex)) {
        return Err(ApiError::bad_sig("sig must be 128 hex characters"));
    }

    let owner_str =
        get_str(obj, "owner").ok_or_else(|| ApiError::bad_sig("envelope has no owner"))?;
    let owner: OwnerKey = owner_str.parse().map_err(|_| {
        if owner_str.starts_with("ed25519:") {
            ApiError::bad_sig("owner pubkey must be 64 hex characters")
        } else {
            ApiError::bad_sig(
                "owner must be `ed25519:<64-hex pubkey>` (ed25519 is the only algorithm; the prefix is the forward-extension point)",
            )
        }
    })?;
    let vk = VerifyingKey::from_bytes(owner.as_bytes())
        .map_err(|_| ApiError::bad_sig("owner is not a valid ed25519 public key"))?;
    let owner_canon = owner.to_string();

    let collection = get_str(obj, "collection")
        .filter(|c| valid_collection(c))
        .ok_or(ApiError::bad_collection())?;

    let created_at = obj
        .get("created_at")
        .and_then(Value::as_i64)
        .map(Timestamp::new)
        .ok_or_else(|| ApiError::ttl_range("created_at must be an integer (unix seconds)"))?;
    let expires_at = obj
        .get("expires_at")
        .and_then(Value::as_i64)
        .map(Timestamp::new)
        .ok_or_else(|| ApiError::ttl_range("expires_at must be an integer (unix seconds)"))?;

    let data = obj
        .get("data")
        .ok_or_else(|| ApiError::bad_json("envelope has no data"))?;
    if !data.is_object() {
        return Err(ApiError::bad_json("data must be a JSON object"));
    }

    let Value::Array(labels_raw) = obj
        .get("labels")
        .ok_or_else(|| ApiError::bad_label("envelope has no labels"))?
    else {
        return Err(ApiError::bad_label("labels must be an array of strings"));
    };
    if labels_raw.len() > 10 {
        return Err(ApiError::bad_label("more than 10 labels"));
    }
    let mut labels: Vec<String> = Vec::with_capacity(labels_raw.len());
    for l in labels_raw {
        match l.as_str() {
            Some(s) if valid_label(s) => labels.push(s.to_string()),
            Some(s) => {
                return Err(ApiError::bad_label(format!(
                    "label `{s}` does not match the label shape rule"
                )));
            }
            None => return Err(ApiError::bad_label("labels must be strings")),
        }
    }

    // ---- blob references ------------------------------------------------
    // Validated metadata: a live event keeps the named blobs until it expires.
    let blobs_raw = obj
        .get("blobs")
        .ok_or_else(|| ApiError::bad_blobs("envelope has no blobs"))?
        .as_array()
        .ok_or_else(|| ApiError::bad_blobs("blobs must be an array of strings"))?;
    if blobs_raw.len() > MAX_BLOB_REFS {
        return Err(ApiError::bad_blobs(format!(
            "more than {MAX_BLOB_REFS} blob references"
        )));
    }
    let mut blobs: Vec<BlobHash> = Vec::with_capacity(blobs_raw.len());
    for item in blobs_raw {
        let Some(s) = item.as_str() else {
            return Err(ApiError::bad_blobs("blobs must be an array of strings"));
        };
        let Ok(hash) = s.parse::<BlobHash>() else {
            return Err(ApiError::bad_blobs(format!(
                "blob reference `{s}` must be 64 lowercase hex characters"
            )));
        };
        if blobs.contains(&hash) {
            return Err(ApiError::bad_blobs("blobs contains a duplicate reference"));
        }
        blobs.push(hash);
    }

    // ---- TTL window ----------------------------------------------------
    // Clock-skew tolerance (CLOCK_SKEW_SECS, inclusive on both bounds):
    // a client clock up to 60s ahead may date `created_at` in the server's
    // future, and a client clock up to 60s behind may send an `expires_at`
    // already in the server's past. The TTL window below still applies
    // unchanged, so an envelope abusing both bounds at once (negative
    // TTL) is rejected there.
    if created_at.get() > now.saturating_add(CLOCK_SKEW_SECS) {
        return Err(ApiError::ttl_range(format!(
            "created_at is more than {CLOCK_SKEW_SECS}s in the future ({} > {})",
            created_at.get(),
            now.saturating_add(CLOCK_SKEW_SECS)
        )));
    }
    if expires_at.get() < now.saturating_sub(CLOCK_SKEW_SECS) {
        return Err(ApiError::ttl_range(format!(
            "expires_at is more than {CLOCK_SKEW_SECS}s in the past ({} < {})",
            expires_at.get(),
            now.saturating_sub(CLOCK_SKEW_SECS)
        )));
    }
    if expires_at.get() > MAX_EXPIRY_SECONDS {
        return Err(ApiError::ttl_range(
            "expires_at beyond the supported timestamp range (9999-12-31)",
        ));
    }
    // Protocol cap: the original TTL must not exceed MAX_TTL_SECONDS
    // (400 days), in every build, with no config knob. This gate is the
    // single ingest chokepoint (publish and both sync paths). A backdated
    // `created_at` therefore also fails when it pushes the TTL over the
    // cap, even if `expires_at` is near; `checked_sub` overflow is out of
    // range, never valid.
    let Some(ttl) = expires_at.get().checked_sub(created_at.get()) else {
        return Err(ApiError::ttl_range("ttl is out of range"));
    };
    if ttl <= MIN_TTL_SECONDS {
        return Err(ApiError::ttl_range(format!(
            "ttl must be > {MIN_TTL_SECONDS}s and <= {}d",
            MAX_TTL_SECONDS / 86400
        )));
    }
    if ttl > MAX_TTL_SECONDS {
        return Err(ApiError::ttl_range(format!(
            "ttl exceeds max_age ({}d)",
            MAX_TTL_SECONDS / 86400
        )));
    }

    // ---- canonical digest + id claim + sig -----------------------------
    let blob_strings: Vec<String> = blobs.iter().map(|h| h.to_hex()).collect();
    let canon_value = digest_value(
        collection,
        created_at.get(),
        expires_at.get(),
        &owner_canon,
        &labels,
        data,
        &blob_strings,
    );
    let canon_bytes = crate::canon::canonical_value(&canon_value);
    let id = EventId::new(Sha256::digest(&canon_bytes).into());
    if id_claim != id {
        return Err(ApiError::bad_sig(
            "envelope does not hash to its claimed id",
        ));
    }
    let mut sig_bytes = [0u8; 64];
    hex::decode_to_slice(sig_hex, &mut sig_bytes)
        .map_err(|_| ApiError::bad_sig("sig must be 128 hex characters"))?;
    verify_sig(id.into_bytes(), sig_bytes, &vk)?;

    // ---- persist-shaped envelope: canonical + (id, sig) ----------------
    let mut served = canon_value;
    if let Value::Object(m) = &mut served {
        m.insert("id".into(), Value::String(id.to_hex()));
        m.insert("sig".into(), Value::String(sig_hex.to_ascii_lowercase()));
    }
    let served_bytes = crate::canon::canonical_value(&served);
    let size = served_bytes.len();

    Ok(ParsedEvent {
        id,
        owner,
        collection: collection.to_string(),
        created_at,
        expires_at,
        labels,
        blobs,
        served_bytes,
        size,
    })
}

fn verify_sig(digest: [u8; 32], sig: [u8; 64], vk: &VerifyingKey) -> ApiResult<()> {
    let sig = Signature::from_bytes(&sig);
    vk.verify(&digest, &sig)
        .map_err(|_| ApiError::bad_sig("signature does not verify"))
}

fn get_str<'a>(obj: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key).and_then(Value::as_str)
}
