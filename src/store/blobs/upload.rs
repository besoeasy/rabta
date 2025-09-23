use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

use sha2::{Digest, Sha256};

use super::abort::Abort;
use super::paths::create_temp_file;
use super::wire::WireCheck;
use crate::types::BlobHash;

/// How long an upload waits for a slot before the relay says "busy".
const UPLOAD_SLOT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an upload may stall between body chunks before it is aborted.
pub const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Concurrent blob uploads allowed per process.
const MAX_CONCURRENT_UPLOADS: usize = 8;

/// Process-wide upload admission. Slots bound concurrent streams; the byte
/// reservation bounds temp files so parallel uploads cannot each pass the
/// per-request watermark check and fill the disk together.
#[derive(Debug)]
pub struct UploadGovernor {
    slots: Arc<tokio::sync::Semaphore>,
    inflight: AtomicI64,
    tmp_budget: i64,
    free_floor: u64,
}

impl UploadGovernor {
    pub fn from_config(cfg: &crate::config::Config) -> Arc<Self> {
        // Temp files may use at most half of the blob admission watermark, so
        // a burst of uploads cannot consume the space reserved for committed
        // data. The floor keeps at least a small amount of disk free for the
        // DB/WAL and the operator.
        let water = cfg.watermark_bytes().max(1);
        let tmp_budget = (water / 2).max(16 * 1024 * 1024).min(water);
        Arc::new(UploadGovernor {
            slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_UPLOADS)),
            inflight: AtomicI64::new(0),
            tmp_budget: tmp_budget.min(i64::MAX as u64) as i64,
            free_floor: cfg.free_floor_bytes(),
        })
    }

    pub fn inflight_bytes(&self) -> i64 {
        self.inflight.load(Ordering::Relaxed)
    }

    async fn acquire(self: &Arc<Self>) -> Result<UploadPermit, Abort> {
        let slot =
            tokio::time::timeout(UPLOAD_SLOT_TIMEOUT, Arc::clone(&self.slots).acquire_owned())
                .await
                .map_err(|_| Abort::Busy)?
                .map_err(|_| Abort::Busy)?;
        Ok(UploadPermit {
            governor: Arc::clone(self),
            reserved: 0,
            _slot: slot,
        })
    }
}

#[cfg(test)]
impl UploadGovernor {
    pub(crate) fn for_test(tmp_budget: i64, free_floor: u64) -> Arc<Self> {
        Arc::new(UploadGovernor {
            slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_UPLOADS)),
            inflight: AtomicI64::new(0),
            tmp_budget,
            free_floor,
        })
    }
}

/// RAII reservation for one upload stream. Dropping it releases the slot and
/// all bytes reserved by the stream, including a staged file not yet installed.
#[derive(Debug)]
pub struct UploadPermit {
    governor: Arc<UploadGovernor>,
    reserved: i64,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

impl UploadPermit {
    /// Reserve `n` bytes against the process-wide temp budget. Released
    /// automatically when the permit drops. Committed admission is decided
    /// later, in the install transaction, against the combined budget when the
    /// blob is already claimed.
    fn try_reserve(&mut self, n: u64) -> Result<(), Abort> {
        let n = i64::try_from(n).map_err(|_| Abort::TooLarge)?;
        loop {
            let current = self.governor.inflight.load(Ordering::Acquire);
            let next = current.saturating_add(n);
            if next > self.governor.tmp_budget {
                return Err(Abort::Busy);
            }
            if self
                .governor
                .inflight
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.reserved = self.reserved.saturating_add(n);
                return Ok(());
            }
        }
    }
}

impl Drop for UploadPermit {
    fn drop(&mut self) {
        if self.reserved != 0 {
            self.governor
                .inflight
                .fetch_sub(self.reserved, Ordering::AcqRel);
        }
    }
}

/// The destination every blob write streams through: temp file + incremental
/// sha256 in one pass, caps enforced
/// *during* the stream.
///
/// This is the blocking half. Async request paths drive it through
/// [`BlobUpload`], which runs it on the blocking pool; tests may still use it
/// directly.
#[derive(Debug)]
pub struct BlobSink {
    file: Option<std::fs::File>,
    hasher: Sha256,
    written: u64,
    max_single: u64,
    path: PathBuf,
    permit: Option<UploadPermit>,
    wire: WireCheck,
    /// Set by `finish`/`discard` so Drop does not remove a file that was
    /// deliberately handed off or already removed.
    done: bool,
}

#[derive(Debug)]
pub struct Staged {
    pub hash: BlobHash,
    pub size: u64,
    pub path: PathBuf, // still temp; caller materializes after commit
    /// Keeps the upload's byte reservation alive until install/refusal, so
    /// concurrent uploads see the staged file in the in-flight total.
    #[allow(dead_code)] // held for its Drop side effect
    permit: Option<UploadPermit>,
}

impl Staged {
    pub fn new(hash: BlobHash, size: u64, path: PathBuf) -> Self {
        Self {
            hash,
            size,
            path,
            permit: None,
        }
    }

    /// Drop the staged temp file when the row was refused or the commit failed.
    pub fn discard(self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // After materialize the temp path no longer exists; after a DB error it
        // still does. Either way this is the last-resort cleanup for paths that
        // do not explicitly call discard().
        let _ = std::fs::remove_file(&self.path);
    }
}

impl BlobSink {
    /// Start one upload stream. A slot bounds concurrency and the process-wide
    /// temp budget bounds staged bytes; whether a claimed blob fits `STORAGE` is
    /// decided by `install_staged` inside the writer transaction, so a full
    /// store can still accept a stream that evicts a cold blob.
    ///
    /// Async request paths use [`BlobUpload`]; this direct constructor is for
    /// tests of the blocking half.
    #[cfg(test)]
    pub async fn start(
        gov: &Arc<UploadGovernor>,
        data_dir: &Path,
        max_single: u64,
    ) -> Result<BlobSink, Abort> {
        let permit = gov.acquire().await?;
        Self::start_blocking(permit, data_dir, max_single)
    }

    /// Blocking half of `start`: free-space floor check and temp-file
    /// creation. Async callers reach it through [`BlobUpload`], which runs it
    /// on the blocking pool.
    fn start_blocking(
        permit: UploadPermit,
        data_dir: &Path,
        max_single: u64,
    ) -> Result<BlobSink, Abort> {
        // Fail closed: if free space cannot be determined, refuse the upload
        // rather than writing into an unknown disk budget.
        match crate::config::free_bytes_opt(data_dir) {
            Some(free) if free >= permit.governor.free_floor => {}
            _ => return Err(Abort::DiskFull),
        }
        let (path, file) = create_temp_file(data_dir)
            .map_err(|e| Abort::Io(format!("cannot create temp file: {e}")))?;
        Ok(BlobSink {
            file: Some(file),
            hasher: Sha256::new(),
            written: 0,
            max_single,
            path,
            permit: Some(permit),
            wire: WireCheck::new(),
            done: false,
        })
    }

    /// Feed one chunk. When a cap is hit, returns an error; the sink keeps
    /// buffering nothing more — the caller drains + discards.
    pub fn push(&mut self, chunk: &[u8]) -> Result<(), Abort> {
        self.written += chunk.len() as u64;
        if self.written > self.max_single {
            return Err(Abort::TooLarge);
        }
        // Container shape is checked before the chunk is written anywhere:
        // a plaintext body is cut off at the first bytes it arrives.
        self.wire.push(chunk)?;
        if let Some(permit) = self.permit.as_mut() {
            permit.try_reserve(chunk.len() as u64)?;
        } else {
            return Err(Abort::Io("sink permit already released".into()));
        }
        let Some(f) = self.file.as_mut() else {
            return Err(Abort::Io("sink already closed".into()));
        };
        self.hasher.update(chunk);
        if let Err(e) = f.write_all(chunk) {
            return Err(Abort::Io(e.to_string()));
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Staged, Abort> {
        if let Err(a) = self.wire.finish(self.written) {
            self.done = true;
            let _ = std::fs::remove_file(&self.path);
            return Err(a);
        }
        let file = self
            .file
            .take()
            .ok_or_else(|| Abort::Io("sink file already closed".into()))?;
        if let Err(e) = file.sync_all() {
            self.done = true;
            let _ = std::fs::remove_file(&self.path);
            return Err(Abort::Io(e.to_string()));
        }
        let hash = BlobHash::new(self.hasher.clone().finalize().into());
        let path = self.path.clone();
        self.done = true;
        Ok(Staged {
            hash,
            size: self.written,
            path,
            permit: self.permit.take(),
        })
    }

    pub fn discard(mut self) {
        self.done = true;
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
    }

    #[cfg(test)]
    pub fn written(&self) -> u64 {
        self.written
    }
}

impl Drop for BlobSink {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        self.done = true;
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Chunks buffered per upload between the async body loop and the blocking
/// writer. Bounded so an upload holds O(1) memory and a slow disk pushes back
/// on the body instead of buffering it.
const UPLOAD_CHANNEL_DEPTH: usize = 4;

/// Async handle for one upload. The blocking half owns the [`BlobSink`] (file
/// writes and SHA-256) on the blocking pool; this half forwards body chunks
/// over a bounded channel and awaits the final `Staged` or `Abort`.
#[derive(Debug)]
pub struct BlobUpload {
    tx: Option<tokio::sync::mpsc::Sender<Vec<u8>>>,
    result: Option<tokio::sync::oneshot::Receiver<Result<Staged, Abort>>>,
    cancel: Arc<AtomicBool>,
}

impl BlobUpload {
    /// Start one upload: reserve a slot, then hand the sink to the blocking
    /// pool. Errors from the blocking half's setup (disk floor, temp file)
    /// come back here before any body byte is accepted.
    pub async fn start(
        gov: &Arc<UploadGovernor>,
        data_dir: &Path,
        max_single: u64,
    ) -> Result<BlobUpload, Abort> {
        let permit = gov.acquire().await?;
        let dir = data_dir.to_path_buf();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(UPLOAD_CHANNEL_DEPTH);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<(), Abort>>();
        let (result_tx, result_rx) = tokio::sync::oneshot::channel::<Result<Staged, Abort>>();
        let cancel = Arc::new(AtomicBool::new(false));
        let task_cancel = Arc::clone(&cancel);
        tokio::task::spawn_blocking(move || {
            let mut sink = match BlobSink::start_blocking(permit, &dir, max_single) {
                Ok(sink) => sink,
                Err(a) => {
                    let _ = ready_tx.send(Err(a));
                    return;
                }
            };
            if ready_tx.send(Ok(())).is_err() {
                // The async half was dropped before it heard back.
                sink.discard();
                return;
            }
            loop {
                if task_cancel.load(Ordering::Acquire) {
                    sink.discard();
                    let _ = result_tx.send(Err(Abort::Io("upload cancelled".into())));
                    return;
                }
                match rx.blocking_recv() {
                    Some(chunk) => {
                        if let Err(a) = sink.push(&chunk) {
                            sink.discard();
                            let _ = result_tx.send(Err(a));
                            return;
                        }
                    }
                    None => {
                        let _ = result_tx.send(sink.finish());
                        return;
                    }
                }
            }
        });
        match ready_rx.await {
            Ok(Ok(())) => Ok(BlobUpload {
                tx: Some(tx),
                result: Some(result_rx),
                cancel,
            }),
            Ok(Err(a)) => Err(a),
            Err(_) => Err(Abort::Io("upload writer failed to start".into())),
        }
    }

    /// Forward one body chunk. Waits while the writer is behind, so the
    /// bounded channel applies backpressure instead of growing memory.
    pub async fn push(&mut self, chunk: &[u8]) -> Result<(), Abort> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(Abort::Io("upload already finished".into()));
        };
        if tx.send(chunk.to_vec()).await.is_ok() {
            return Ok(());
        }
        // The writer stopped: report the error it recorded instead of the
        // channel failure.
        self.tx.take();
        match self.take_result().await {
            Ok(staged) => {
                staged.discard();
                Err(Abort::Io("upload writer finished early".into()))
            }
            Err(a) => Err(a),
        }
    }

    async fn take_result(&mut self) -> Result<Staged, Abort> {
        let Some(rx) = self.result.take() else {
            return Err(Abort::Io("upload result already taken".into()));
        };
        match rx.await {
            Ok(r) => r,
            Err(_) => Err(Abort::Io("upload writer disappeared".into())),
        }
    }

    /// Close the stream and wait for the staged file (or the writer's error).
    pub async fn finish(mut self) -> Result<Staged, Abort> {
        self.tx.take();
        self.take_result().await
    }

    /// Abort the upload and wait until its temp file and byte reservation are
    /// gone. Used on timeout, body error and wire/cap rejection.
    pub async fn discard(mut self) {
        self.cancel.store(true, Ordering::Release);
        self.tx.take();
        if let Ok(staged) = self.take_result().await {
            staged.discard();
        }
    }
}

impl Drop for BlobUpload {
    fn drop(&mut self) {
        // Client disconnect or a cancelled task: stop the writer; it discards
        // the sink (temp file + reservation) on its way out.
        self.cancel.store(true, Ordering::Release);
        self.tx.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{init_dirs, wire_wrap};
    use crate::types::BlobHash;

    #[tokio::test]
    async fn staging_is_bounded_by_the_temp_budget_not_live_bytes() {
        let dir = temp_dir("blob-stage-past-watermark");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, 0);

        // The store may already be at its admission watermark; staging the
        // upload that will evict a cold blob must still be possible. Only the
        // install transaction decides whether it fits.
        let mut first = BlobSink::start(&gov, &dir, 100).await.unwrap();
        let body = wire_wrap(&[1u8; 61]);
        first.push(&body).unwrap();
        assert_eq!(first.written(), body.len() as u64);

        drop(first);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn temp_budget_bounds_parallel_upload_bytes() {
        let dir = temp_dir("blob-temp-budget");
        init_dirs(&dir).unwrap();
        let gov = test_governor(100, 0);

        let mut first = BlobSink::start(&gov, &dir, 100).await.unwrap();
        let body = wire_wrap(&[1u8; 4]);
        first.push(&body).unwrap();

        let mut second = BlobSink::start(&gov, &dir, 100).await.unwrap();
        let other = wire_wrap(&[2u8; 10]);
        assert!(matches!(second.push(&other), Err(Abort::Busy)));
        assert_eq!(gov.inflight_bytes(), body.len() as i64);

        drop(first);
        drop(second);
        assert_eq!(gov.inflight_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dropped_sink_removes_temp_file_and_releases_bytes() {
        let dir = temp_dir("blob-sink-drop");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, 0);

        let mut sink = BlobSink::start(&gov, &dir, 100).await.unwrap();
        let body = wire_wrap(&[1u8; 10]);
        sink.push(&body).unwrap();
        assert_eq!(gov.inflight_bytes(), body.len() as i64);
        assert_eq!(tmp_files(&dir), 1);

        drop(sink);
        assert_eq!(gov.inflight_bytes(), 0);
        assert_eq!(tmp_files(&dir), 0, "cancelled upload leaked its temp file");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn staged_keeps_reservation_until_install_or_drop() {
        let dir = temp_dir("blob-staged-reservation");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, 0);

        let mut sink = BlobSink::start(&gov, &dir, 100).await.unwrap();
        let body = wire_wrap(&[1u8; 10]);
        sink.push(&body).unwrap();
        let staged = sink.finish().unwrap();
        assert_eq!(
            gov.inflight_bytes(),
            body.len() as i64,
            "staged file lost its reservation"
        );

        drop(staged);
        assert_eq!(gov.inflight_bytes(), 0);
        assert_eq!(tmp_files(&dir), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn free_space_floor_refuses_uploads() {
        let dir = temp_dir("blob-free-floor");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, u64::MAX);

        let err = BlobSink::start(&gov, &dir, 100).await.unwrap_err();
        assert!(matches!(err, Abort::DiskFull));
        assert_eq!(tmp_files(&dir), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two uploads starting in the same clock tick must never share a temp
    /// path; `File::create` would truncate the first stream.
    #[tokio::test]
    async fn parallel_uploads_get_distinct_temp_files() {
        let dir = temp_dir("blob-tmp-unique");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000_000, 0);

        let a = BlobSink::start(&gov, &dir, 1024).await.unwrap();
        let b = BlobSink::start(&gov, &dir, 1024).await.unwrap();

        assert_ne!(a.path, b.path, "uploads shared a temp path");
        assert!(a.path.is_file() && b.path.is_file());
        assert_eq!(tmp_files(&dir), 2);

        drop(a);
        drop(b);
        assert_eq!(tmp_files(&dir), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn async_upload_writes_hashes_and_returns_staged() {
        use sha2::{Digest, Sha256};
        let dir = temp_dir("blob-upload-async");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let wrapped = wire_wrap(&[0x5Au8; 700]);
        let mut up = BlobUpload::start(&gov, &dir, 10_000).await.unwrap();
        for chunk in wrapped.chunks(64) {
            up.push(chunk).await.unwrap();
        }
        let staged = up.finish().await.unwrap();

        let expect: [u8; 32] = Sha256::digest(&wrapped).into();
        assert_eq!(staged.hash, BlobHash::new(expect));
        assert_eq!(staged.hash.to_hex(), hex::encode(expect));
        assert_eq!(staged.size as usize, wrapped.len());
        assert_eq!(std::fs::read(&staged.path).unwrap(), wrapped);
        assert_eq!(
            gov.inflight_bytes(),
            wrapped.len() as i64,
            "staged file lost its reservation"
        );

        staged.discard();
        assert_eq!(gov.inflight_bytes(), 0);
        assert_eq!(tmp_files(&dir), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn async_upload_propagates_wire_error_and_cleans_up() {
        let dir = temp_dir("blob-upload-async-wire");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let mut up = BlobUpload::start(&gov, &dir, 10_000).await.unwrap();
        let jpeg: Vec<u8> = [[0xFF, 0xD8, 0xFF].as_slice(), &[0u8; 100][..]].concat();
        // The writer may reject while the chunk is still queued, so the
        // error can surface on the next call or on finish.
        let err = match up.push(&jpeg).await {
            Err(a) => a,
            Ok(()) => up.finish().await.unwrap_err(),
        };
        assert!(matches!(err, Abort::NotEncrypted));
        assert_eq!(tmp_files(&dir), 0, "rejected upload leaked its temp file");
        assert_eq!(gov.inflight_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn async_upload_enforces_the_single_blob_cap() {
        let dir = temp_dir("blob-upload-async-cap");
        init_dirs(&dir).unwrap();
        let gov = test_governor(10_000, 0);

        let mut up = BlobUpload::start(&gov, &dir, 100).await.unwrap();
        let body = wire_wrap(&[1u8; 200]);
        let err = match up.push(&body).await {
            Err(a) => a,
            Ok(()) => up.finish().await.unwrap_err(),
        };
        assert!(matches!(err, Abort::TooLarge));
        assert_eq!(tmp_files(&dir), 0);
        assert_eq!(gov.inflight_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn async_upload_discard_removes_temp_file_and_releases_budget() {
        let dir = temp_dir("blob-upload-async-discard");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, 0);

        let mut up = BlobUpload::start(&gov, &dir, 100).await.unwrap();
        up.push(&wire_wrap(&[1u8; 10])).await.unwrap();
        up.discard().await;

        assert_eq!(tmp_files(&dir), 0, "discarded upload leaked its temp file");
        assert_eq!(gov.inflight_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn dropping_async_upload_eventually_removes_temp_file() {
        let dir = temp_dir("blob-upload-async-drop");
        init_dirs(&dir).unwrap();
        let gov = test_governor(1_000, 0);

        let mut up = BlobUpload::start(&gov, &dir, 100).await.unwrap();
        up.push(&wire_wrap(&[3u8; 10])).await.unwrap();
        assert_eq!(tmp_files(&dir), 1);
        drop(up);

        // Cancellation is synchronous (no await in Drop); the blocking half
        // finishes its current chunk and cleans up shortly after.
        for _ in 0..200 {
            if tmp_files(&dir) == 0 && gov.inflight_bytes() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(tmp_files(&dir), 0, "dropped upload leaked its temp file");
        assert_eq!(gov.inflight_bytes(), 0, "dropped upload leaked its budget");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
