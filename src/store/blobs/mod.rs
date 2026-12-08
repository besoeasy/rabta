//! Blob store: on-disk layout, wire-format validation, upload admission,
//! install/dedupe/delete, unclaimed trimming, expiry and pressure passes,
//! access tracking, and boot hygiene.

// The re-exports below are the stable path (`crate::store::blobs::X`) for items
// that now live in submodules. This crate is a binary, so nothing is externally
// reachable and the compiler flags the re-export map as unused imports even
// though the paths are part of this module's API by design.
#![allow(unused_imports)]

mod abort;
mod access;
mod hygiene;
mod install;
mod passes;
mod paths;
mod trim;
mod upload;
mod wire;

#[cfg(test)]
mod test_util;

pub use abort::Abort;
pub use access::{AccessFlusher, AccessTracker, touch_blob};
pub use hygiene::{TMP_FILE_TTL, boot_hygiene, cleanup_tmp};
pub use install::{
    BlobInsertResult, Install, UnlinkQueue, blob_is_claimed, delete_blob, delete_blob_with,
    insert_blob_row, install_staged, install_staged_keep, materialize,
};
pub use passes::{
    BlobPassReport, blob_pass, blob_pass_with, blob_pressure_pass_with, reconcile_blob_expiry,
    refresh_blob_expiry,
};
pub use paths::{blob_path, init_dirs, tmp_dir};
pub use trim::{UnclaimedEviction, trim_unclaimed, unclaimed_stats};
pub use upload::{BlobSink, BlobUpload, Staged, UPLOAD_IDLE_TIMEOUT, UploadGovernor, UploadPermit};
pub use wire::{
    BLOB_MAGIC, BLOB_WIRE_HEADER_LEN, BLOB_WIRE_MIN_LEN, BLOB_WIRE_MIN_PAYLOAD, BLOB_WIRE_SALT_LEN,
    BLOB_WIRE_TAG_LEN, BLOB_WIRE_VERSION, WireCheck, validate_wire_file,
};

#[cfg(test)]
pub(crate) use wire::wire_wrap;
