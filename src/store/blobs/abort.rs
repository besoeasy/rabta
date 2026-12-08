use crate::error::ApiError;

#[derive(Debug)]
pub enum Abort {
    TooLarge,
    /// Upload slots or the temp-file budget are exhausted; retry shortly.
    Busy,
    /// Free disk space is below the configured safety floor.
    DiskFull,
    /// Body is not a RABTA1 encrypted container: the relay stores
    /// client-encrypted blobs only, and never learns any key.
    NotEncrypted,
    Io(String),
}

impl From<Abort> for ApiError {
    fn from(a: Abort) -> Self {
        match a {
            Abort::TooLarge => ApiError::too_large("single blob exceeds 0.1% of STORAGE"),
            Abort::Busy => ApiError::busy(),
            Abort::DiskFull => ApiError::disk_full(),
            Abort::NotEncrypted => ApiError::blob_not_encrypted(),
            Abort::Io(m) => ApiError::internal(m),
        }
    }
}
