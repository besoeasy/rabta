use axum::http::HeaderMap;
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};

use crate::error::{ApiError, ApiResult};
use crate::identity::NodeIdentity;

pub const TIMESTAMP_TOLERANCE_SECS: i64 = 60;

pub fn build_signature_string(timestamp: i64, nonce: &str, body_hash_hex: &str) -> String {
    format!(
        "rabta-sync-v1\nPOST\n{}\n{timestamp}\n{nonce}\n{body_hash_hex}\n",
        crate::api::routes::SYNC
    )
}

pub struct AuthenticatedPeer {
    pub peer_key_hex: String,
}

/// Verify request headers, Ed25519 signature, timestamp drift, and nonce freshness.
///
/// Order matters: nothing touches the database until the signature has
/// verified. Consuming the nonce (or pruning) before verification would
/// let anyone burn a victim's nonce with a garbage body, and let
/// unauthenticated callers force writes inside the writer lock. All
/// pre-verification failures return one generic error so the response
/// is not an oracle for which check failed; `replay` is distinct
/// because reaching it now requires a valid signature.
pub fn verify_sync_request(
    c: &Connection,
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> ApiResult<AuthenticatedPeer> {
    let fail = || ApiError::unauthorized("sync authentication failed");

    let node_header = headers
        .get("x-rabta-node")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(fail)?;

    let peer_key_hex = node_header.strip_prefix("ed25519:").ok_or_else(fail)?;

    if peer_key_hex.len() != 64 {
        return Err(fail());
    }
    let peer_key_bytes = hex::decode(peer_key_hex).map_err(|_| fail())?;
    let peer_key: [u8; 32] = peer_key_bytes.try_into().map_err(|_| fail())?;

    let timestamp_str = headers
        .get("x-rabta-timestamp")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(fail)?;
    let timestamp: i64 = timestamp_str.parse().map_err(|_| fail())?;

    // checked_sub + unsigned_abs: a crafted extreme timestamp must be
    // rejected, never overflow (panic in debug, wrap in release).
    let drift = now.checked_sub(timestamp).ok_or_else(fail)?;
    if drift.unsigned_abs() > TIMESTAMP_TOLERANCE_SECS as u64 {
        return Err(fail());
    }

    let nonce_str = headers
        .get("x-rabta-nonce")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(fail)?;
    let nonce_bytes = BASE64_URL_SAFE_NO_PAD
        .decode(nonce_str)
        .map_err(|_| fail())?;
    if nonce_bytes.len() < 16 || nonce_bytes.len() > 64 {
        return Err(fail());
    }

    let sig_str = headers
        .get("x-rabta-signature")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(fail)?;
    let sig_bytes = BASE64_URL_SAFE_NO_PAD.decode(sig_str).map_err(|_| fail())?;
    if sig_bytes.len() != 64 {
        return Err(fail());
    }
    let sig_array: [u8; 64] = sig_bytes.try_into().map_err(|_| fail())?;
    let sig = Signature::from_bytes(&sig_array);

    let body_hash = Sha256::digest(body);
    let body_hash_hex = hex::encode(body_hash);
    let sig_input = build_signature_string(timestamp, nonce_str, &body_hash_hex);

    let vk = VerifyingKey::from_bytes(&peer_key).map_err(|_| fail())?;

    vk.verify(sig_input.as_bytes(), &sig).map_err(|_| fail())?;

    // Signature valid: consume the nonce and opportunistically prune
    // expired nonces. Both writes happen only for authenticated peers.
    let _ = c.execute(
        "DELETE FROM sync_nonces WHERE expires_at < ?1",
        params![now],
    );
    let inserted = c
        .execute(
            "INSERT OR IGNORE INTO sync_nonces (peer_key, nonce, expires_at) VALUES (?1, ?2, ?3)",
            params![
                &peer_key[..],
                &nonce_bytes[..],
                // Expire from the signed timestamp, not receipt time: a
                // request signed at S can first be accepted at S-tolerance,
                // so receipt-based expiry (now+60) would prune the nonce
                // while the timestamp is still valid — reopening replay
                // for up to a second window. S+2*tolerance covers the
                // whole acceptance window [S-tolerance, S+tolerance].
                timestamp.saturating_add(2 * TIMESTAMP_TOLERANCE_SECS)
            ],
        )
        .map_err(|_| ApiError::internal("nonce store failure"))?;
    if inserted == 0 {
        return Err(ApiError::replay("nonce already seen"));
    }

    Ok(AuthenticatedPeer {
        peer_key_hex: peer_key_hex.to_lowercase(),
    })
}

/// Sign an outbound sync request and populate authentication headers.
pub fn create_signed_headers(
    identity: &NodeIdentity,
    body: &[u8],
    now: i64,
) -> Vec<(&'static str, String)> {
    let mut nonce = [0u8; 16];
    getrandom::getrandom(&mut nonce).expect("random nonce");
    let nonce_b64 = BASE64_URL_SAFE_NO_PAD.encode(nonce);

    let body_hash = Sha256::digest(body);
    let body_hash_hex = hex::encode(body_hash);

    let sig_input = build_signature_string(now, &nonce_b64, &body_hash_hex);
    let sig = identity.sign(sig_input.as_bytes());
    let sig_b64 = BASE64_URL_SAFE_NO_PAD.encode(sig);

    vec![
        ("x-rabta-node", identity.public_key_string()),
        ("x-rabta-timestamp", now.to_string()),
        ("x-rabta-nonce", nonce_b64),
        ("x-rabta-signature", sig_b64),
        ("content-type", "application/json".to_string()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_700_000_000;

    fn test_conn() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE sync_nonces (
                 peer_key   BLOB(32) NOT NULL,
                 nonce      BLOB NOT NULL,
                 expires_at INTEGER NOT NULL,
                 PRIMARY KEY (peer_key, nonce)
             );",
        )
        .unwrap();
        c
    }

    fn headers_for(identity: &NodeIdentity, body: &[u8]) -> HeaderMap {
        headers_for_at(identity, body, NOW)
    }

    fn headers_for_at(identity: &NodeIdentity, body: &[u8], ts: i64) -> HeaderMap {
        create_signed_headers(identity, body, ts)
            .into_iter()
            .map(|(k, v)| {
                (
                    axum::http::HeaderName::from_static(k),
                    axum::http::HeaderValue::from_str(&v).unwrap(),
                )
            })
            .collect()
    }

    fn nonce_count(c: &Connection) -> i64 {
        c.query_row("SELECT COUNT(*) FROM sync_nonces", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    }

    #[test]
    fn valid_request_accepted_and_nonce_recorded() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        let headers = headers_for(&identity, body);

        let peer = verify_sync_request(&c, &headers, body, NOW).unwrap();
        assert_eq!(
            peer.peer_key_hex,
            identity
                .public_key_string()
                .strip_prefix("ed25519:")
                .unwrap()
        );
        assert_eq!(nonce_count(&c), 1);
    }

    #[test]
    fn bad_signature_does_not_consume_nonce() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        let headers = headers_for(&identity, body);

        // Same headers, tampered body: signature must fail…
        assert!(verify_sync_request(&c, &headers, br#"{"hello":"evil"}"#, NOW).is_err());
        assert_eq!(nonce_count(&c), 0, "failed verification wrote a nonce");

        // …and the original request still verifies afterwards (no poisoning).
        assert!(verify_sync_request(&c, &headers, body, NOW).is_ok());
        assert_eq!(nonce_count(&c), 1);
    }

    #[test]
    fn replayed_valid_request_rejected() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        let headers = headers_for(&identity, body);

        assert!(verify_sync_request(&c, &headers, body, NOW).is_ok());
        let err = verify_sync_request(&c, &headers, body, NOW).err().unwrap();
        assert_eq!(err.code, "replay");
    }

    #[test]
    fn nonce_lives_for_full_timestamp_window() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        // Signed 60s in the future; first accepted at NOW (drift = 60).
        let headers = headers_for_at(&identity, body, NOW + 60);
        assert!(verify_sync_request(&c, &headers, body, NOW).is_ok());

        // At NOW+119 the timestamp is still valid (drift 59). Receipt-based
        // expiry (NOW+60) would have pruned the nonce and let this replay
        // through; signed-timestamp expiry (NOW+180) must still reject it.
        let err = verify_sync_request(&c, &headers, body, NOW + 119)
            .err()
            .unwrap();
        assert_eq!(err.code, "replay");
    }

    #[test]
    fn unauthenticated_flood_writes_nothing() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        let zero_sig = BASE64_URL_SAFE_NO_PAD.encode([0u8; 64]);

        for _ in 0..20 {
            let mut headers = headers_for(&identity, body);
            headers.insert(
                "x-rabta-signature",
                axum::http::HeaderValue::from_str(&zero_sig).unwrap(),
            );
            assert!(verify_sync_request(&c, &headers, body, NOW).is_err());
        }
        assert_eq!(
            nonce_count(&c),
            0,
            "unauthenticated requests grew the table"
        );
    }

    #[test]
    fn extreme_timestamp_rejected_without_panic() {
        let c = test_conn();
        let identity = NodeIdentity::generate();
        let body = br#"{"hello":"peer"}"#;
        let mut headers = headers_for(&identity, body);
        headers.insert(
            "x-rabta-timestamp",
            axum::http::HeaderValue::from_str(&i64::MIN.to_string()).unwrap(),
        );
        assert!(verify_sync_request(&c, &headers, body, NOW).is_err());
        assert_eq!(nonce_count(&c), 0);
    }
}
