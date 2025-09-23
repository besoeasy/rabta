//! Typed wire primitives shared by the store, API and sync layers.
//!
//! Each type is a thin, private-field wrapper over the raw representation so a
//! raw id cannot be mixed up with a hash, an owner key or a timestamp. The text
//! and SQL encodings are exactly the ones the node has always used on the wire
//! and on disk: lowercase hex for ids and hashes, `ed25519:<hex>` for owners,
//! and a plain integer for unix seconds.

use std::fmt;
use std::str::FromStr;

/// Failure to parse a wire primitive from its text form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseError {
    message: &'static str,
}

impl ParseError {
    const fn new(message: &'static str) -> Self {
        Self { message }
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for ParseError {}

/// Exactly 32 bytes of lowercase hex, for the strict text form.
fn decode_hex32_strict(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(s, &mut out).ok()?;
    Some(out)
}

macro_rules! hash_newtype {
    ($name:ident, $what:literal) => {
        /// A 32-byte wire identifier. The field is private: construct it with
        /// [`Self::new`] and read it with the accessors.
        #[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Debug)]
        pub struct $name([u8; 32]);

        impl $name {
            pub const fn new(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }

            pub const fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }

            pub const fn into_bytes(self) -> [u8; 32] {
                self.0
            }

            /// Decode a stored 32-byte value; `None` for any other length.
            pub fn from_slice(bytes: &[u8]) -> Option<Self> {
                bytes.try_into().ok().map(Self)
            }

            /// Lowercase hex, the canonical text form.
            pub fn to_hex(self) -> String {
                hex::encode(self.0)
            }

            /// Accept mixed-case hex. HTTP path segments and peer-supplied
            /// values historically accepted either case; the canonical form
            /// is still lowercase.
            pub fn from_hex_lenient(s: &str) -> Result<Self, ParseError> {
                decode_hex32_strict(&s.to_ascii_lowercase())
                    .map(Self)
                    .ok_or_else(|| {
                        ParseError::new(concat!($what, " must be exactly 64 hex characters"))
                    })
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&hex::encode(self.0))
            }
        }

        impl FromStr for $name {
            type Err = ParseError;

            /// Strict: exactly 64 lowercase hex characters.
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                decode_hex32_strict(s).map(Self).ok_or_else(|| {
                    ParseError::new(concat!(
                        $what,
                        " must be exactly 64 lowercase hex characters"
                    ))
                })
            }
        }

        impl From<[u8; 32]> for $name {
            fn from(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }
        }

        impl From<$name> for [u8; 32] {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.to_hex())
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = String::deserialize(deserializer)?;
                Self::from_hex_lenient(&s).map_err(serde::de::Error::custom)
            }
        }

        impl rusqlite::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(rusqlite::types::ToSqlOutput::Borrowed(
                    rusqlite::types::ValueRef::Blob(&self.0),
                ))
            }
        }

        impl rusqlite::types::FromSql for $name {
            fn column_result(
                value: rusqlite::types::ValueRef<'_>,
            ) -> rusqlite::types::FromSqlResult<Self> {
                let blob = value.as_blob()?;
                Self::from_slice(blob).ok_or(rusqlite::types::FromSqlError::InvalidType)
            }
        }
    };
}

hash_newtype!(EventId, "event id");
hash_newtype!(BlobHash, "blob hash");

/// An Ed25519 public key, in the protocol's `ed25519:<64-hex>` text form.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Debug)]
pub struct OwnerKey([u8; 32]);

impl OwnerKey {
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub const fn into_bytes(self) -> [u8; 32] {
        self.0
    }

    /// Bare lowercase hex, without the `ed25519:` prefix.
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }
}

impl fmt::Display for OwnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ed25519:{}", hex::encode(self.0))
    }
}

impl FromStr for OwnerKey {
    type Err = ParseError;

    /// `ed25519:` followed by 64 hex characters (either case); the stored and
    /// displayed form is lowercase.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let hex_part = s
            .strip_prefix("ed25519:")
            .ok_or_else(|| ParseError::new("owner key must be `ed25519:<64-hex>`"))?;
        let bytes = decode_hex32_strict(&hex_part.to_ascii_lowercase()).ok_or_else(|| {
            ParseError::new("owner key must be `ed25519:` followed by 64 hex characters")
        })?;
        Ok(Self(bytes))
    }
}

impl From<[u8; 32]> for OwnerKey {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl From<OwnerKey> for [u8; 32] {
    fn from(value: OwnerKey) -> Self {
        value.0
    }
}

impl serde::Serialize for OwnerKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> serde::Deserialize<'de> for OwnerKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

impl rusqlite::ToSql for OwnerKey {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::Borrowed(
            rusqlite::types::ValueRef::Blob(&self.0),
        ))
    }
}

impl rusqlite::types::FromSql for OwnerKey {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        let blob = value.as_blob()?;
        <[u8; 32]>::try_from(blob)
            .map(Self)
            .map_err(|_| rusqlite::types::FromSqlError::InvalidType)
    }
}

/// Unix seconds. Serializes as a plain JSON integer and stores as a SQLite
/// INTEGER, exactly like the raw `i64` it replaces.
#[derive(
    Copy,
    Clone,
    Eq,
    PartialEq,
    Hash,
    Ord,
    PartialOrd,
    Debug,
    Default,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(transparent)]
pub struct Timestamp(i64);

impl Timestamp {
    pub const fn new(seconds: i64) -> Self {
        Self(seconds)
    }

    /// The raw unix-seconds value, for arithmetic and legacy APIs.
    pub const fn get(self) -> i64 {
        self.0
    }

    pub const fn saturating_add(self, seconds: i64) -> Self {
        Self(self.0.saturating_add(seconds))
    }

    pub const fn saturating_sub(self, seconds: i64) -> Self {
        Self(self.0.saturating_sub(seconds))
    }
}

impl From<i64> for Timestamp {
    fn from(seconds: i64) -> Self {
        Self(seconds)
    }
}

impl From<Timestamp> for i64 {
    fn from(value: Timestamp) -> Self {
        value.0
    }
}

impl rusqlite::ToSql for Timestamp {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.0))
    }
}

impl rusqlite::types::FromSql for Timestamp {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        i64::column_result(value).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn json<T: serde::Serialize>(v: &T) -> String {
        serde_json::to_string(v).unwrap()
    }

    #[test]
    fn event_id_text_form_round_trips() {
        let id = EventId::new([0xabu8; 32]);
        assert_eq!(id.to_string(), "ab".repeat(32));
        assert_eq!(id.to_hex(), "ab".repeat(32));
        assert_eq!(id.to_string().parse::<EventId>().unwrap(), id);
        assert_eq!(id.as_bytes(), &[0xabu8; 32]);
        assert_eq!(id.into_bytes(), [0xabu8; 32]);
    }

    #[test]
    fn strict_hex_rejects_uppercase_short_and_non_hex() {
        assert!(("AB".repeat(32)).parse::<EventId>().is_err());
        assert!(("ab".repeat(31)).parse::<EventId>().is_err());
        assert!(("zz".repeat(32)).parse::<EventId>().is_err());
        assert!(("ab".repeat(32)).parse::<BlobHash>().is_ok());
        assert!(
            BlobHash::from_hex_lenient(&"AB".repeat(32)).is_ok(),
            "the lenient boundary parser keeps accepting mixed case"
        );
    }

    #[test]
    fn hash_parsing_rejects_traversal_and_garbage() {
        // Peer-supplied hashes are untrusted: only 64 hex characters decode.
        for bad in [
            "",
            "ab",
            "../../../etc/passwd",
            &("../".repeat(21) + "ab"),
            &format!("{}etc/passwd", "a".repeat(54)),
            &"a".repeat(63),
            &"a".repeat(65),
            &"g".repeat(64),
            &("ab".repeat(31) + "zz"),
        ] {
            assert!(BlobHash::from_hex_lenient(bad).is_err(), "accepted {bad:?}");
        }
        assert!(BlobHash::from_hex_lenient(&"ab".repeat(32)).is_ok());
    }

    #[test]
    fn owner_key_text_form_carries_the_prefix() {
        let key = OwnerKey::new([0x11u8; 32]);
        assert_eq!(key.to_string(), format!("ed25519:{}", "11".repeat(32)));
        assert_eq!(key.to_hex(), "11".repeat(32));
        assert_eq!(
            format!("ed25519:{}", "11".repeat(32))
                .parse::<OwnerKey>()
                .unwrap(),
            key
        );
        // Mixed case normalizes; a missing prefix or short key is refused.
        let upper = format!("ed25519:{}", "AB".repeat(32));
        assert_eq!(
            upper.parse::<OwnerKey>().unwrap(),
            OwnerKey::new([0xab; 32])
        );
        assert!("ab".repeat(32).parse::<OwnerKey>().is_err());
        assert!("ed25519:ab".parse::<OwnerKey>().is_err());
    }

    #[test]
    fn serde_matches_the_historical_wire_format() {
        let id = EventId::new([1u8; 32]);
        let hash = BlobHash::new([2u8; 32]);
        let owner = OwnerKey::new([3u8; 32]);
        let ts = Timestamp::new(1_700_000_000);

        assert_eq!(json(&id), format!("\"{}\"", "01".repeat(32)));
        assert_eq!(json(&hash), format!("\"{}\"", "02".repeat(32)));
        assert_eq!(json(&owner), format!("\"ed25519:{}\"", "03".repeat(32)));
        assert_eq!(json(&ts), "1700000000");

        // Deserialization accepts the same shapes, and timestamps stay integers.
        let back: EventId = serde_json::from_str(&json(&id)).unwrap();
        assert_eq!(back, id);
        let back: Timestamp = serde_json::from_str("1700000000").unwrap();
        assert_eq!(back, ts);
        assert!(serde_json::from_str::<Timestamp>("\"1700000000\"").is_err());
    }

    #[test]
    fn sqlite_encoding_is_unchanged() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE t (id BLOB(32), owner BLOB(32), at INTEGER);")
            .unwrap();
        let id = EventId::new([0x44u8; 32]);
        let owner = OwnerKey::new([0x55u8; 32]);
        let at = Timestamp::new(1_700_000_123);
        c.execute(
            "INSERT INTO t(id, owner, at) VALUES (?1, ?2, ?3)",
            rusqlite::params![id, owner, at],
        )
        .unwrap();

        let raw: (Vec<u8>, Vec<u8>, i64) = c
            .query_row("SELECT id, owner, at FROM t", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(raw.0, vec![0x44; 32], "id must stay a raw 32-byte blob");
        assert_eq!(raw.1, vec![0x55; 32], "owner must stay a raw 32-byte blob");
        assert_eq!(raw.2, 1_700_000_123, "timestamp must stay an integer");

        let back: (EventId, OwnerKey, Timestamp) = c
            .query_row("SELECT id, owner, at FROM t", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(back, (id, owner, at));

        // A blob of the wrong length is a type error, not a silent zero id.
        c.execute("INSERT INTO t(id, owner, at) VALUES (x'00', x'00', 0)", [])
            .unwrap();
        let bad: rusqlite::Result<EventId> =
            c.query_row("SELECT id FROM t WHERE length(id) = 1", [], |r| r.get(0));
        assert!(bad.is_err());
    }
}
