use std::path::Path;

use super::abort::Abort;

// ---------------------------------------------------------------------------
// Blob wire format: the only shape the relay accepts. Clients encrypt
// end-to-end (AEAD under a key the relay never sees) and upload the wrapped
// container; the relay validates shape, never content.
//
//   "RABTA1" | ver | salt(16) | ciphertext(min 25) | tag(16)
//
// The hash address stays SHA-256 over the wrapped bytes, so dedup, Range,
// ETag and the reaper are unchanged.
// ---------------------------------------------------------------------------
pub const BLOB_MAGIC: [u8; 6] = *b"RABTA1";
pub const BLOB_WIRE_VERSION: u8 = 1;
pub const BLOB_WIRE_SALT_LEN: usize = 16;
pub const BLOB_WIRE_TAG_LEN: usize = 16;
pub const BLOB_WIRE_MIN_PAYLOAD: usize = 25;
pub const BLOB_WIRE_HEADER_LEN: usize = BLOB_MAGIC.len() + 1 + BLOB_WIRE_SALT_LEN;
pub const BLOB_WIRE_MIN_LEN: usize =
    BLOB_WIRE_HEADER_LEN + BLOB_WIRE_MIN_PAYLOAD + BLOB_WIRE_TAG_LEN;
/// Entropy screen on the body: uncompressed plaintexts (text, BMP, RAW)
/// fail it; real ciphertext and compressed media pass. Best-effort.
const WIRE_ENTROPY_SAMPLE: usize = 4096;
const WIRE_ENTROPY_FLOOR_BITS: f64 = 5.5;
const WIRE_ENTROPY_MIN_SAMPLE: usize = 256;

/// Streaming validator: checks the magic + version as soon as the first
/// bytes arrive (so a plaintext body is cut off before it is received),
/// then screens the entropy of the first payload bytes. Inspection only —
/// every byte still goes to the file and the hash.
pub struct WireCheck {
    header: [u8; BLOB_WIRE_HEADER_LEN],
    header_filled: usize,
    entropy_sample: [u8; WIRE_ENTROPY_SAMPLE],
    entropy_len: usize,
    entropy_done: bool,
}

impl std::fmt::Debug for WireCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WireCheck")
            .field("header_filled", &self.header_filled)
            .field("entropy_len", &self.entropy_len)
            .finish()
    }
}

impl WireCheck {
    pub fn new() -> Self {
        Self {
            header: [0u8; BLOB_WIRE_HEADER_LEN],
            header_filled: 0,
            entropy_sample: [0u8; WIRE_ENTROPY_SAMPLE],
            entropy_len: 0,
            entropy_done: false,
        }
    }

    /// Inspect one chunk. Returns `NotEncrypted` the moment the header is
    /// bad; every byte still belongs to the file and the hash.
    pub fn push(&mut self, chunk: &[u8]) -> Result<(), Abort> {
        if self.header_filled < BLOB_WIRE_HEADER_LEN {
            let take = (BLOB_WIRE_HEADER_LEN - self.header_filled).min(chunk.len());
            self.header[self.header_filled..self.header_filled + take]
                .copy_from_slice(&chunk[..take]);
            self.header_filled += take;
            if self.header_filled > BLOB_MAGIC.len() {
                if self.header[..6] != BLOB_MAGIC {
                    return Err(Abort::NotEncrypted);
                }
                if self.header[6] != BLOB_WIRE_VERSION {
                    return Err(Abort::NotEncrypted);
                }
            }
        }
        if !self.entropy_done {
            let take = (WIRE_ENTROPY_SAMPLE - self.entropy_len).min(chunk.len());
            self.entropy_sample[self.entropy_len..self.entropy_len + take]
                .copy_from_slice(&chunk[..take]);
            self.entropy_len += take;
            if self.entropy_len == WIRE_ENTROPY_SAMPLE {
                self.entropy_done = true;
            }
        }
        Ok(())
    }

    /// Final shape gate: minimum length + payload entropy.
    pub fn finish(&self, total_len: u64) -> Result<(), Abort> {
        if self.header_filled < BLOB_WIRE_HEADER_LEN || total_len < BLOB_WIRE_MIN_LEN as u64 {
            return Err(Abort::NotEncrypted);
        }
        let sample = &self.entropy_sample[..self.entropy_len];
        if sample.len() >= WIRE_ENTROPY_MIN_SAMPLE {
            let n = sample.len() as f64;
            if shannon_bits(sample, n) < WIRE_ENTROPY_FLOOR_BITS {
                return Err(Abort::NotEncrypted);
            }
        }
        Ok(())
    }
}

fn shannon_bits(sample: &[u8], n: f64) -> f64 {
    let mut freq = [0u32; 256];
    for &b in sample {
        freq[b as usize] += 1;
    }
    freq.iter()
        .filter(|f| **f > 0)
        .map(|f| {
            let p = *f as f64 / n;
            -p * p.log2()
        })
        .sum()
}

/// Wrap into a valid RABTA1 container (tests and harnesses). The payload is
/// deterministic pseudo-random: real containers are ciphertext-like, so the
/// entropy screen passes regardless of the body bytes.
#[cfg(test)]
pub(crate) fn wire_wrap(body: &[u8]) -> Vec<u8> {
    let payload_len = body.len().max(BLOB_WIRE_MIN_PAYLOAD);
    let mut out = Vec::with_capacity(BLOB_WIRE_HEADER_LEN + payload_len + BLOB_WIRE_TAG_LEN);
    out.extend_from_slice(&BLOB_MAGIC);
    out.push(BLOB_WIRE_VERSION);
    let mut state = 0x9E3779B97F4A7C15u64 ^ (body.len() as u64);
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..BLOB_WIRE_SALT_LEN + payload_len + BLOB_WIRE_TAG_LEN {
        out.push(next() as u8);
    }
    out
}

/// Authoritative full-shape check for a fully-staged file (covers blobs a
/// peer's worker downloaded as well as local uploads).
pub fn validate_wire_file(path: &Path) -> Result<(), Abort> {
    use std::io::Read;
    let meta = std::fs::metadata(path).map_err(|e| Abort::Io(e.to_string()))?;
    if meta.len() < BLOB_WIRE_MIN_LEN as u64 {
        return Err(Abort::NotEncrypted);
    }
    let mut f = std::fs::File::open(path).map_err(|e| Abort::Io(e.to_string()))?;
    let mut head = [0u8; BLOB_WIRE_HEADER_LEN];
    f.read_exact(&mut head)
        .map_err(|e| Abort::Io(e.to_string()))?;
    if head[..6] != BLOB_MAGIC || head[6] != BLOB_WIRE_VERSION {
        return Err(Abort::NotEncrypted);
    }
    let sample_len = WIRE_ENTROPY_SAMPLE.min((meta.len() as usize) - BLOB_WIRE_HEADER_LEN);
    if sample_len >= WIRE_ENTROPY_MIN_SAMPLE {
        let mut sample = vec![0u8; sample_len];
        f.read_exact(&mut sample)
            .map_err(|e| Abort::Io(e.to_string()))?;
        if shannon_bits(&sample, sample_len as f64) < WIRE_ENTROPY_FLOOR_BITS {
            return Err(Abort::NotEncrypted);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{BlobSink, Install, init_dirs, install_staged};
    use crate::types::BlobHash;

    #[tokio::test]
    async fn wire_container_is_accepted_and_hashed_over_wrapped_bytes() {
        use sha2::{Digest, Sha256};
        let dir = temp_dir("blob-wire-accept");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let mut sink = BlobSink::start(&gov, &dir, 10_000).await.unwrap();
        // Split the container across pushes to exercise chunk boundaries.
        let wrapped = wire_wrap(&[0xABu8; 512]);
        sink.push(&wrapped[..10]).unwrap();
        sink.push(&wrapped[10..300]).unwrap();
        sink.push(&wrapped[300..]).unwrap();
        let staged = sink.finish().unwrap();

        let expect: [u8; 32] = Sha256::digest(&wrapped).into();
        assert_eq!(staged.hash, BlobHash::new(expect));
        assert_eq!(staged.size as usize, wrapped.len());
        assert_eq!(staged.hash.to_hex(), hex::encode(expect));

        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let r = install_staged(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(r, Install::Fresh);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn plaintext_magic_is_cut_off_at_the_first_bytes() {
        let dir = temp_dir("blob-wire-jpeg");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let mut sink = BlobSink::start(&gov, &dir, 10_000).await.unwrap();
        let jpeg: Vec<u8> = [[0xFF, 0xD8, 0xFF].as_slice(), &[0u8; 100][..]].concat();
        assert!(matches!(sink.push(&jpeg), Err(Abort::NotEncrypted)));
        sink.discard();
        assert_eq!(tmp_files(&dir), 0, "rejected upload leaked its temp file");
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn short_and_low_entropy_bodies_are_rejected() {
        let dir = temp_dir("blob-wire-shapes");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let container = |payload: &[u8]| {
            let mut out = Vec::new();
            out.extend_from_slice(&BLOB_MAGIC);
            out.push(BLOB_WIRE_VERSION);
            out.extend_from_slice(&[0x42u8; BLOB_WIRE_SALT_LEN]);
            out.extend_from_slice(payload);
            out.extend_from_slice(&[0x42u8; BLOB_WIRE_TAG_LEN]);
            out
        };

        // Too short: header + tag do not fit (44 bytes < 64).
        let mut sink = BlobSink::start(&gov, &dir, 10_000).await.unwrap();
        sink.push(&container(&[1u8; 5])).unwrap();
        assert!(matches!(sink.finish(), Err(Abort::NotEncrypted)));

        // Long enough but low entropy: 600 bytes of 'A' behind a real header.
        let mut sink = BlobSink::start(&gov, &dir, 10_000).await.unwrap();
        sink.push(&container(&[b'A'; 600])).unwrap();
        assert!(matches!(sink.finish(), Err(Abort::NotEncrypted)));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
