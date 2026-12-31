use super::super::local::LocalFile;
use super::*;
use crate::backend::cache::full_file_cache::cache_store::CacheAdvice;
use crate::io::virtual_file::VirtualFile;
use crate::sys;
use anyhow::{bail, Result};
use async_trait::async_trait;
use bytes::Bytes;
use nix::errno::Errno;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::{Notify, Semaphore};

#[derive(Debug, Clone)]
struct SlowFirstReadSource {
    inner: Arc<SlowFirstReadSourceInner>,
}

#[derive(Debug)]
struct SlowFirstReadSourceInner {
    data: Vec<u8>,
    block_size: u64,
    hang: Duration,
    calls: Mutex<HashMap<u64, usize>>,
    attempts: AtomicUsize,
}

impl SlowFirstReadSource {
    fn new(data: Vec<u8>, block_size: u64, hang: Duration) -> Self {
        Self {
            inner: Arc::new(SlowFirstReadSourceInner {
                data,
                block_size,
                hang,
                calls: Mutex::new(HashMap::new()),
                attempts: AtomicUsize::new(0),
            }),
        }
    }

    fn attempts(&self) -> usize {
        self.inner.attempts.load(Ordering::Acquire)
    }
}

#[async_trait]
impl VirtualFile for SlowFirstReadSource {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let block_id = offset / self.inner.block_size;
        self.inner.attempts.fetch_add(1, Ordering::AcqRel);
        let first_for_block = {
            let mut calls = self.inner.calls.lock().unwrap();
            let calls = calls.entry(block_id).or_default();
            *calls += 1;
            *calls == 1
        };
        if first_for_block {
            tokio::time::sleep(self.inner.hang).await;
        }
        let size = self.inner.data.len() as u64;
        if offset >= size || len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset.saturating_add(len as u64).min(size);
        Ok(Bytes::copy_from_slice(
            &self.inner.data[offset as usize..end as usize],
        ))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("slow first read source is read-only");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.inner.data.len() as u64)
    }
}

#[derive(Debug, Clone)]
struct ControlledSource {
    inner: Arc<ControlledSourceInner>,
}

#[derive(Debug)]
struct ControlledSourceInner {
    data: Vec<u8>,
    block_size: u64,
    calls: Mutex<HashMap<u64, usize>>,
    failures: Mutex<HashMap<u64, usize>>,
    panic_next: AtomicBool,
    gates: Mutex<HashMap<u64, Arc<Semaphore>>>,
    changed: Notify,
    completed: AtomicUsize,
}

impl ControlledSource {
    fn new(data: Vec<u8>, block_size: u64) -> Self {
        Self {
            inner: Arc::new(ControlledSourceInner {
                data,
                block_size,
                calls: Mutex::new(HashMap::new()),
                failures: Mutex::new(HashMap::new()),
                panic_next: AtomicBool::new(false),
                gates: Mutex::new(HashMap::new()),
                changed: Notify::new(),
                completed: AtomicUsize::new(0),
            }),
        }
    }

    fn fail_block(&self, block_id: u64, times: usize) {
        self.inner.failures.lock().unwrap().insert(block_id, times);
    }

    fn panic_next_read(&self) {
        self.inner.panic_next.store(true, Ordering::Release);
    }

    fn gate_block(&self, block_id: u64) {
        self.inner
            .gates
            .lock()
            .unwrap()
            .insert(block_id, Arc::new(Semaphore::new(0)));
    }

    fn release_block(&self, block_id: u64) {
        if let Some(gate) = self.inner.gates.lock().unwrap().get(&block_id) {
            gate.add_permits(1);
        }
    }

    fn calls(&self, block_id: u64) -> usize {
        self.inner
            .calls
            .lock()
            .unwrap()
            .get(&block_id)
            .copied()
            .unwrap_or(0)
    }

    fn completed(&self) -> usize {
        self.inner.completed.load(Ordering::Acquire)
    }

    async fn wait_calls(&self, block_id: u64, expected: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if self.calls(block_id) >= expected {
                    break;
                }
                let notified = self.inner.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.calls(block_id) >= expected {
                    break;
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for source calls");
    }
}

#[async_trait]
impl VirtualFile for ControlledSource {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let block_id = offset / self.inner.block_size;
        {
            let mut calls = self.inner.calls.lock().unwrap();
            *calls.entry(block_id).or_default() += 1;
        }
        self.inner.changed.notify_waiters();
        let gate = self.inner.gates.lock().unwrap().get(&block_id).cloned();
        if let Some(gate) = gate {
            let permit = gate.acquire().await.expect("gate open");
            permit.forget();
        }
        assert!(
            !self.inner.panic_next.swap(false, Ordering::AcqRel),
            "forced source panic"
        );
        let should_fail = {
            let mut failures = self.inner.failures.lock().unwrap();
            let remaining = failures.entry(block_id).or_default();
            if *remaining > 0 {
                *remaining -= 1;
                true
            } else {
                false
            }
        };
        if should_fail {
            bail!("forced source failure for block {block_id}");
        }
        let size = self.inner.data.len() as u64;
        if offset >= size || len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset.saturating_add(len as u64).min(size);
        self.inner.completed.fetch_add(1, Ordering::Release);
        self.inner.changed.notify_waiters();
        Ok(Bytes::copy_from_slice(
            &self.inner.data[offset as usize..end as usize],
        ))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("controlled source is read-only");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.inner.data.len() as u64)
    }
}

#[derive(Debug, Clone)]
struct MockSource {
    inner: Arc<MockSourceInner>,
}

#[derive(Debug)]
struct MockSourceInner {
    data: Vec<u8>,
    read_calls: AtomicUsize,
    delay: Duration,
}

impl MockSource {
    fn new(data: Vec<u8>, delay: Duration) -> Self {
        Self {
            inner: Arc::new(MockSourceInner {
                data,
                read_calls: AtomicUsize::new(0),
                delay,
            }),
        }
    }

    fn read_calls(&self) -> usize {
        self.inner.read_calls.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone)]
struct EvictTrackingSource {
    inner: Arc<EvictTrackingSourceInner>,
}

#[derive(Debug)]
struct EvictTrackingSourceInner {
    data: Vec<u8>,
    evict_range_calls: AtomicUsize,
    evict_all_calls: AtomicUsize,
}

impl EvictTrackingSource {
    fn new(data: Vec<u8>) -> Self {
        Self {
            inner: Arc::new(EvictTrackingSourceInner {
                data,
                evict_range_calls: AtomicUsize::new(0),
                evict_all_calls: AtomicUsize::new(0),
            }),
        }
    }

    fn evict_range_calls(&self) -> usize {
        self.inner.evict_range_calls.load(Ordering::Relaxed)
    }

    fn evict_all_calls(&self) -> usize {
        self.inner.evict_all_calls.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl VirtualFile for EvictTrackingSource {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let size = self.inner.data.len() as u64;
        if offset >= size || len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset.saturating_add(len as u64).min(size);
        Ok(Bytes::copy_from_slice(
            &self.inner.data[offset as usize..end as usize],
        ))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("evict tracking source is read-only");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.inner.data.len() as u64)
    }

    async fn evict_range(&self, _offset: u64, _len: u64) -> Result<()> {
        self.inner.evict_range_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn evict_all(&self) -> Result<()> {
        self.inner.evict_all_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct CountingFsSource {
    inner: Arc<CountingFsSourceInner>,
}

#[derive(Debug)]
struct CountingFsSourceInner {
    data: HashMap<String, Vec<u8>>,
    open_calls: AtomicUsize,
    fail_open: AtomicBool,
}

impl CountingFsSource {
    fn new(entries: impl IntoIterator<Item = (String, Vec<u8>)>) -> Self {
        Self {
            inner: Arc::new(CountingFsSourceInner {
                data: entries.into_iter().collect(),
                open_calls: AtomicUsize::new(0),
                fail_open: AtomicBool::new(false),
            }),
        }
    }

    fn open_calls(&self) -> usize {
        self.inner.open_calls.load(Ordering::Relaxed)
    }

    fn set_fail_open(&self, value: bool) {
        self.inner.fail_open.store(value, Ordering::Relaxed);
    }
}

#[async_trait]
impl CachedFsSource for CountingFsSource {
    async fn open(&self, pathname: &str, _flags: u32, _mode: u32) -> Result<Arc<dyn VirtualFile>> {
        self.inner.open_calls.fetch_add(1, Ordering::Relaxed);
        if self.inner.fail_open.load(Ordering::Relaxed) {
            bail!("forced source open failure");
        }
        let data = self
            .inner
            .data
            .get(pathname)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("source path not found"))?;
        Ok(Arc::new(MockSource::new(data, Duration::ZERO)))
    }

    async fn access(&self, pathname: &str, _mode: i32) -> Result<()> {
        if self.inner.data.contains_key(pathname) {
            Ok(())
        } else {
            bail!("source path not found");
        }
    }
}

#[async_trait]
impl VirtualFile for MockSource {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_calls.fetch_add(1, Ordering::Relaxed);
        if !self.inner.delay.is_zero() {
            tokio::time::sleep(self.inner.delay).await;
        }
        let size = self.inner.data.len() as u64;
        if offset >= size || len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset.saturating_add(len as u64).min(size);
        Ok(Bytes::copy_from_slice(
            &self.inner.data[offset as usize..end as usize],
        ))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("mock source is read-only");
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.inner.data.len() as u64)
    }
}

fn test_options(root: &Path) -> FileCacheBackendOptions {
    FileCacheBackendOptions {
        cache_dir: root.to_path_buf(),
        capacity_bytes: 1024 * 1024,
        block_size: 256 * 4096,
        ..Default::default()
    }
}

fn uniform_char_random_data(size: usize, seed: u64) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed);
    (0..size).map(|_| rng.random::<u8>()).collect()
}

async fn write_local_file(path: &Path, data: &[u8]) -> Result<()> {
    let file = LocalFile::new(path)?;
    let _ = file.write_at(0, data).await?;
    file.sync().await?;
    Ok(())
}

fn assert_err_contains(err: &anyhow::Error, needle: &str) {
    let message = err.to_string();
    assert!(
        message.contains(needle),
        "expected error containing `{needle}`, got `{message}`"
    );
}

fn err_is_errno(err: &anyhow::Error, errno: Errno) -> bool {
    err.downcast_ref::<Errno>()
        .is_some_and(|value| *value == errno)
}

fn background_config() -> crate::config::DownloadConfig {
    crate::config::DownloadConfig {
        delay: 0,
        delay_extra: 0,
        max_mbps: 0,
        try_cnt: 1,
        block_size: 4096,
        concurrency: 1,
        max_inflight_blocks: 1,
        ..Default::default()
    }
}

async fn wait_cached(file: &CachedFile, offset: u64, len: usize) {
    tokio::time::timeout(Duration::from_secs(4), async {
        while file.query(offset, len).await.expect("query cache") != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for cached range");
}

async fn wait_not_registered(backend: &FileCacheBackend, cache_id: &str) {
    tokio::time::timeout(Duration::from_secs(4), async {
        while backend.bk_download_registered(cache_id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for download registration cleanup");
}

#[tokio::test]
async fn test_background_download_exposes_completed_block_before_task_finishes() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload = vec![7u8; 8192];
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    source.gate_block(1);
    let file = backend
        .open_file_with_source_size(
            "exposes-completed-block",
            source.clone(),
            payload.len() as u64,
        )
        .await
        .expect("open cached file");

    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit background download");
    wait_cached(file.as_ref(), 0, 4096).await;
    source.wait_calls(1, 1).await;

    let cache_only = backend
        .open_cache_only("exposes-completed-block", payload.len() as u64)
        .await
        .expect("open cache-only handle");
    let first = cache_only
        .read_at(0, 4096)
        .await
        .expect("read completed background block from cache only");
    assert_eq!(first.as_ref(), &payload[..4096]);
    assert!(cache_only.read_at(4096, 4096).await.is_err());
    assert_eq!(
        source.calls(0),
        1,
        "block 0 must land from exactly one source read"
    );

    source.release_block(1);
    wait_cached(file.as_ref(), 0, payload.len()).await;
}

#[tokio::test(flavor = "current_thread")]
async fn test_background_download_registers_dedup_key_before_worker_poll() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![1u8; 4096], 4096));
    source.gate_block(0);
    let file = backend
        .open_file_with_source_size("submit-dedup", source.clone(), 4096)
        .await
        .expect("open cached file");

    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("first submit");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("duplicate submit");
    assert!(backend.bk_download_registered(file.cache_id()));
    assert_eq!(
        backend.bk_download_registered_count(),
        1,
        "duplicate submit must not register a second task"
    );

    source.release_block(0);
    wait_cached(file.as_ref(), 0, 4096).await;
    wait_not_registered(&backend, file.cache_id()).await;
    assert_eq!(source.calls(0), 1);
}

#[tokio::test]
async fn test_background_download_panic_releases_dedup_registration() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let panicking = Arc::new(ControlledSource::new(vec![12u8; 4096], 4096));
    panicking.panic_next_read();
    let file = backend
        .open_file_with_source_size("panic-cleanup", panicking.clone(), 4096)
        .await
        .expect("open cached file");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit panicking task");
    panicking.wait_calls(0, 1).await;
    wait_not_registered(&backend, file.cache_id()).await;

    let healthy = Arc::new(ControlledSource::new(vec![13u8; 4096], 4096));
    file.set_source(Some(healthy.clone()));
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("resubmit after panic");
    wait_cached(file.as_ref(), 0, 4096).await;
    assert_eq!(healthy.calls(0), 1);
}

#[tokio::test]
async fn test_background_download_retry_reads_only_missing_blocks() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload = vec![4u8; 8192];
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    source.fail_block(1, 1);
    let file = backend
        .open_file_with_source_size("retry-missing", source.clone(), payload.len() as u64)
        .await
        .expect("open cached file");
    let mut config = background_config();
    config.try_cnt = 2;
    backend
        .submit_bk_download(file.clone(), config, None)
        .expect("submit");

    source.wait_calls(1, 2).await;
    wait_cached(file.as_ref(), 0, payload.len()).await;
    assert_eq!(source.calls(0), 1);
    assert_eq!(source.calls(1), 2);
}

#[tokio::test]
async fn test_active_background_download_prevents_eviction() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![5u8; 8192], 4096));
    source.gate_block(1);
    let file = backend
        .open_file_with_source_size("active-eviction", source.clone(), 8192)
        .await
        .expect("open cached file");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit");
    source.wait_calls(1, 1).await;
    drop(file);

    assert_eq!(backend.evict_by_size(4096).await.expect("evict"), 0);
    assert_eq!(
        backend.file_stats("active-eviction").unwrap().bytes_used,
        4096
    );
    source.release_block(1);
    // Drain the scheduler before the test tears down its runtime/tempdir.
    tokio::time::timeout(Duration::from_secs(3), backend.shutdown_bk_downloads())
        .await
        .expect("background download shutdown did not drain");
}

#[tokio::test]
async fn test_background_download_shutdown_drains_started_io_without_new_dispatch() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![7u8; 8192], 4096));
    source.gate_block(0);
    let file = backend
        .open_file_with_source_size("shutdown-started", source.clone(), 8192)
        .await
        .expect("open cached file");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit");
    source.wait_calls(0, 1).await;

    drop(file);
    // Let the started block read finish, then close the scheduler. On the
    // current-thread runtime the shutdown leader flips `running` before the
    // woken read continues, so no new block is dispatched after the drain.
    source.release_block(0);
    tokio::time::timeout(Duration::from_secs(3), backend.shutdown_bk_downloads())
        .await
        .expect("shutdown did not drain");
    assert_eq!(source.completed(), 1, "started I/O was not drained");
    assert_eq!(source.calls(1), 0, "shutdown dispatched a new block");
}

#[tokio::test]
async fn test_background_download_saturated_scheduler_completes_all_tasks() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.bk_download_max_concurrent_files = 1;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");

    // Three independent files share a single file slot, so their downloads
    // run serially; saturation must queue, never skip or reject.
    let mut files = Vec::new();
    let mut payloads = Vec::new();
    for index in 0..3u64 {
        let payload = uniform_char_random_data(2 * 4096, 0x5a00 + index);
        let src_path = tmp.path().join(format!("saturated-{index}"));
        write_local_file(&src_path, &payload)
            .await
            .expect("write source");
        let source = Arc::new(LocalFile::open_ro(&src_path).expect("open source"));
        let file = backend
            .open_file_with_source_size(format!("saturated-{index}"), source, payload.len() as u64)
            .await
            .expect("open cached file");
        backend
            .submit_bk_download(file.clone(), background_config(), None)
            .expect("submit must not fail under saturation");
        files.push(file);
        payloads.push(payload);
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        while backend.bk_download_registered_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("saturated scheduler did not drain all tasks");

    for (file, payload) in files.iter().zip(payloads.iter()) {
        wait_cached(file.as_ref(), 0, payload.len()).await;
        let got = file
            .read_at(0, payload.len())
            .await
            .expect("read cached file");
        assert_eq!(got.as_ref(), payload.as_slice());
    }
}

#[tokio::test]
async fn test_pending_background_download_keeps_entry_evictable() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![14u8; 8192], 4096));
    let file = backend
        .open_file_with_source_size("pending-eviction", source.clone(), 8192)
        .await
        .expect("open cached file");
    file.refill_range(0, 4096)
        .await
        .expect("prefill first block");
    assert_eq!(source.calls(0), 1);

    // A task with a huge configured delay never leaves the waiting phase
    // during the test: it is registered but holds no cache entry, so the
    // entry stays evictable.
    let mut config = background_config();
    config.delay = 3600;
    backend
        .submit_bk_download(file.clone(), config, None)
        .expect("submit");
    assert!(backend.bk_download_registered(file.cache_id()));
    drop(file);

    assert_eq!(backend.evict_by_size(4096).await.expect("evict"), 4096);
    assert!(backend.file_stats("pending-eviction").is_none());

    // Do not leak the pending timer past the test.
    backend.shutdown_bk_downloads().await;
}

#[tokio::test]
async fn test_background_download_block_timeout_reissues_read() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.bk_download_hedge_timeout = Duration::from_millis(50);
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload = vec![15u8; 4096];
    // The first read attempt per block hangs past the hedge timeout; the
    // reissued read returns immediately.
    let source = Arc::new(SlowFirstReadSource::new(
        payload.clone(),
        4096,
        Duration::from_millis(300),
    ));
    let file = backend
        .open_file_with_source_size("hedge-reissue", source.clone(), 4096)
        .await
        .expect("open cached file");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit");

    wait_cached(file.as_ref(), 0, 4096).await;
    assert!(
        source.attempts() >= 2,
        "timed-out block read must be reissued, attempts={}",
        source.attempts()
    );
    let cache_only = backend
        .open_cache_only("hedge-reissue", 4096)
        .await
        .expect("cache-only handle");
    assert_eq!(
        cache_only
            .read_at(0, 4096)
            .await
            .expect("read cached block")
            .as_ref(),
        payload.as_slice()
    );
}

#[tokio::test]
async fn test_background_download_chunk_fills_multiple_cache_blocks_per_read() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload: Vec<u8> = (0..16384).map(|v| (v % 251) as u8).collect();
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    let file = backend
        .open_file_with_source_size("chunk-coalesce", source.clone(), payload.len() as u64)
        .await
        .expect("open cached file");
    let mut config = background_config();
    config.block_size = 16384; // one chunk covers four 4096-byte cache blocks
    backend
        .submit_bk_download(file.clone(), config, None)
        .expect("submit");

    wait_cached(file.as_ref(), 0, payload.len()).await;
    // One source request filled all four cache blocks.
    assert_eq!(source.calls(0), 1);
    assert_eq!(source.calls(1), 0);
    assert_eq!(source.calls(2), 0);
    assert_eq!(source.calls(3), 0);
    let data = file.read_at(0, payload.len()).await.expect("cached read");
    assert_eq!(data.as_ref(), payload.as_slice());
}

#[tokio::test]
async fn test_background_download_chunk_skips_cached_blocks_and_splits_runs() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload: Vec<u8> = (0..16384).map(|v| (v % 251) as u8).collect();
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    let file = backend
        .open_file_with_source_size("chunk-runs", source.clone(), payload.len() as u64)
        .await
        .expect("open cached file");
    // Foreground pre-fill of block 1 before the background download starts.
    let pre = file.read_at(4096, 4096).await.expect("foreground prefill");
    assert_eq!(pre.as_ref(), &payload[4096..8192]);
    assert_eq!(source.calls(1), 1);

    let mut config = background_config();
    config.block_size = 16384; // chunk [0,4) splits into runs [0] and [2,3]
    backend
        .submit_bk_download(file.clone(), config, None)
        .expect("submit");
    wait_cached(file.as_ref(), 0, payload.len()).await;

    assert_eq!(source.calls(1), 1, "cached block must not be re-read");
    assert_eq!(source.calls(0), 1, "run [0] is a single source read");
    assert_eq!(
        source.calls(2),
        1,
        "run [2,3] is a single source read at offset 8192"
    );
    assert_eq!(source.calls(3), 0);
    let data = file.read_at(0, payload.len()).await.expect("cached read");
    assert_eq!(data.as_ref(), payload.as_slice());
}

#[tokio::test]
async fn test_foreground_waits_for_background_loader_at_refill_limit() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    // Two 64-block chunks elect 128 cache blocks, reaching
    // DEFAULT_MAX_REFILLING while both source reads are gated.
    let payload = vec![43u8; 128 * 4096];
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    source.gate_block(0);
    source.gate_block(64);
    let file = backend
        .open_file_with_source_size(
            "foreground-dedup-limit",
            source.clone(),
            payload.len() as u64,
        )
        .await
        .expect("open cached file");
    let mut config = background_config();
    config.block_size = 64 * 4096;
    config.concurrency = 2;
    config.max_inflight_blocks = 2;
    backend
        .submit_bk_download(file.clone(), config, None)
        .expect("submit");
    source.wait_calls(0, 1).await;
    source.wait_calls(64, 1).await;

    let target_block = 32u64;
    let foreground_file = file.clone();
    let foreground =
        tokio::spawn(async move { foreground_file.read_at(target_block * 4096, 4096).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        source.calls(target_block),
        0,
        "foreground must wait for the elected background loader, not read the source again"
    );
    source.release_block(0);
    source.release_block(64);
    let data = tokio::time::timeout(Duration::from_secs(2), foreground)
        .await
        .expect("foreground read must complete")
        .expect("foreground task")
        .expect("foreground read");
    assert_eq!(
        data.as_ref(),
        &payload[target_block as usize * 4096..(target_block as usize + 1) * 4096]
    );
}

struct RemoteTaggedSource {
    inner: Arc<ControlledSource>,
    domain: crate::download_gate::QosDomain,
}

#[async_trait]
impl VirtualFile for RemoteTaggedSource {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.inner.read_at(offset, len).await
    }
    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.inner.write_at(offset, data).await
    }
    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }
    fn remote_qos_domain(&self) -> Option<crate::download_gate::QosDomain> {
        Some(self.domain.clone())
    }
}

#[tokio::test]
async fn test_background_download_not_throttled_by_local_hits_or_healthy_remote_misses() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.bk_download_max_inflight_blocks = 4;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    let domain = crate::download_gate::QosDomain::RegistryDirect(format!(
        "test-qos-cache-{}",
        std::process::id()
    ));
    let qos = crate::download_gate::global_qos();

    let fg_ctrl = Arc::new(ControlledSource::new(vec![11u8; 2 * 4096], 4096));
    let fg_file = backend
        .open_file_with_source_size(
            "qos-fg-file",
            Arc::new(RemoteTaggedSource {
                inner: Arc::clone(&fg_ctrl),
                domain: domain.clone(),
            }),
            2 * 4096,
        )
        .await
        .unwrap();

    // Local cache hit never touches fg_inflight.
    fg_file.read_at(0, 4096).await.unwrap();
    fg_file.read_at(0, 4096).await.unwrap();
    assert_eq!((fg_ctrl.calls(0), qos.fg_inflight(&domain)), (1, 0));

    // Real foreground cache miss reports fg_inflight == 1.
    fg_ctrl.gate_block(1);
    let fg_reader = fg_file.clone();
    let fg_miss = tokio::spawn(async move { fg_reader.read_at(4096, 4096).await });
    fg_ctrl.wait_calls(1, 1).await;
    assert_eq!(qos.fg_inflight(&domain), 1);

    // 4-chunk background download dispatches all 4 in parallel and skips active_refills.
    let bk_ctrl = Arc::new(ControlledSource::new(vec![22u8; 4 * 4096], 4096));
    for block in 0..4 {
        bk_ctrl.gate_block(block);
    }
    let bk_file = backend
        .open_file_with_source_size(
            "qos-bk-file",
            Arc::new(RemoteTaggedSource {
                inner: Arc::clone(&bk_ctrl),
                domain: domain.clone(),
            }),
            4 * 4096,
        )
        .await
        .unwrap();
    let mut cfg = background_config();
    cfg.block_size = 4096;
    cfg.concurrency = 4;
    cfg.max_inflight_blocks = 4;
    backend
        .submit_bk_download(bk_file.clone(), cfg, None)
        .unwrap();

    for block in 0..4 {
        bk_ctrl.wait_calls(block, 1).await;
    }
    assert_eq!(backend.active_refills.load(Ordering::Relaxed), 1);

    fg_ctrl.release_block(1);
    for block in 0..4 {
        bk_ctrl.release_block(block);
    }
    fg_miss.await.unwrap().unwrap();
    wait_cached(bk_file.as_ref(), 0, 4 * 4096).await;
    assert_eq!(qos.fg_inflight(&domain), 0);
}

#[tokio::test]
async fn test_startup_pack_dispatches_when_background_file_slots_saturated() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.bk_download_max_concurrent_files = 1;
    options.bk_download_max_inflight_blocks = 2;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    // Saturate the single background file slot with a gated task.
    let bk_src = Arc::new(ControlledSource::new(vec![9u8; 4096], 4096));
    bk_src.gate_block(0);
    let bk = backend
        .open_file_with_source_size("sat-bg", bk_src.clone(), 4096)
        .await
        .unwrap();
    let mut cfg = background_config();
    cfg.block_size = 4096;
    cfg.concurrency = 1;
    backend.submit_bk_download(bk, cfg, None).unwrap();
    bk_src.wait_calls(0, 1).await;

    // Submit a startup pack while file_slots is full: dispatcher must still run it immediately.
    let pack_src = Arc::new(ControlledSource::new(vec![0u8; 16], 16));
    let handle = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "startup-under-saturated-bg".to_string(),
            pack_source: pack_src.clone(),
            pack_size: 16,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(10),
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle.wait_terminal())
        .await
        .expect("startup pack must dispatch without waiting on background file_slots");
    assert_eq!(pack_src.calls(0), 1);

    bk_src.release_block(0);
    backend.shutdown_bk_downloads().await;
}

#[tokio::test]
async fn test_stale_startup_pack_handle_drop_does_not_cancel_newer_task() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    // First submission reaches a terminal phase while handle1 stays alive.
    let first_src = Arc::new(ControlledSource::new(vec![0u8; 16], 16));
    let handle1 = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "shared-pack-key".to_string(),
            pack_source: first_src,
            pack_size: 16,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(10),
        })
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), handle1.wait_terminal())
            .await
            .expect("first startup pack must reach terminal"),
        crate::backend::cache::StartupPackPhase::Failed
    );

    // A second submission with the same key starts a fresh live task.
    let second_src = Arc::new(ControlledSource::new(vec![0u8; 128], 64));
    second_src.gate_block(0);
    let handle2 = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "shared-pack-key".to_string(),
            pack_source: second_src.clone(),
            pack_size: 128,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(10),
        })
        .unwrap();
    second_src.wait_calls(0, 1).await;

    // Dropping the stale handle from task 1 must NOT cancel or deregister task 2.
    drop(handle1);
    assert_eq!(
        handle2.phase(),
        crate::backend::cache::StartupPackPhase::Running,
        "stale handle drop must not cancel or evict a newer live task"
    );
    assert!(handle2.stats().is_some());

    second_src.release_block(0);
    let final_phase = tokio::time::timeout(Duration::from_secs(2), handle2.wait_terminal())
        .await
        .expect("second startup pack must finish after gate release");
    assert_eq!(
        final_phase,
        crate::backend::cache::StartupPackPhase::Failed,
        "second task should fail on magic probe rather than being Canceled by stale handle1"
    );
    backend.shutdown_bk_downloads().await;
}

#[tokio::test]
async fn test_shutdown_drains_inflight_startup_pack_without_deadlock() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    let pack_src = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    pack_src.gate_block(0);
    let handle = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "shutdown-inflight-startup".to_string(),
            pack_source: pack_src.clone(),
            pack_size: 64,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(30),
        })
        .unwrap();
    pack_src.wait_calls(0, 1).await;

    // Shutdown aborts the in-flight JoinSet startup future while its read is blocked;
    // the RAII guard must transition the task to Canceled and unwind cleanly so
    // neither shutdown nor existing handles hang.
    tokio::time::timeout(Duration::from_secs(2), backend.shutdown_bk_downloads())
        .await
        .expect("shutdown must not deadlock when an in-flight startup pack is aborted");
    assert_eq!(
        handle.phase(),
        crate::backend::cache::StartupPackPhase::Canceled,
        "aborted in-flight startup pack must transition to Canceled"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), handle.wait_terminal())
            .await
            .expect("handle.wait_terminal must not hang after shutdown abort"),
        crate::backend::cache::StartupPackPhase::Canceled
    );
}

#[tokio::test]
async fn test_startup_pack_panic_marks_failed_and_allows_fresh_submission() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    let pack_src = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    pack_src.panic_next_read();
    let panicked_handle = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "panic-startup-pack".to_string(),
            pack_source: pack_src.clone(),
            pack_size: 64,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(30),
        })
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), panicked_handle.wait_terminal())
            .await
            .expect("panicked startup pack must transition to terminal phase"),
        crate::backend::cache::StartupPackPhase::Failed
    );

    // A new submission for the same key while the scheduler is still open must
    // spawn a fresh task instead of re-attaching to the dead panicked run.
    let retry_src = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    let retry_handle = backend
        .submit_startup_pack(crate::backend::cache::StartupPackSubmission {
            task_key: "panic-startup-pack".to_string(),
            pack_source: retry_src.clone(),
            pack_size: 64,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(30),
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), retry_src.wait_calls(0, 1))
        .await
        .expect("fresh submission after panic must be dispatched");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), retry_handle.wait_terminal())
            .await
            .expect("retry startup pack must complete"),
        crate::backend::cache::StartupPackPhase::Failed
    );

    tokio::time::timeout(Duration::from_secs(2), backend.shutdown_bk_downloads())
        .await
        .expect("shutdown must drain cleanly after a startup pack task panics");
}

#[tokio::test]
async fn test_stop_cancels_queued_startup_packs_for_waiting_handles() {
    let tmp = tempdir().unwrap();
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options).await.unwrap();

    // Saturate both startup pack slots so the 3rd submission stays Queued.
    let src1 = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    let src2 = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    let src3 = Arc::new(ControlledSource::new(vec![0u8; 64], 64));
    src1.gate_block(0);
    src2.gate_block(0);

    let make_sub =
        |key: &str, src: Arc<ControlledSource>| crate::backend::cache::StartupPackSubmission {
            task_key: key.to_string(),
            pack_source: src,
            pack_size: 64,
            index_sha256: "0".repeat(64),
            mem_virtual_size: 1 << 20,
            layers: vec![],
            timeout: Duration::from_secs(30),
        };

    let h1 = backend
        .submit_startup_pack(make_sub("stop-slot-1", src1.clone()))
        .unwrap();
    let h2 = backend
        .submit_startup_pack(make_sub("stop-slot-2", src2.clone()))
        .unwrap();
    src1.wait_calls(0, 1).await;
    src2.wait_calls(0, 1).await;

    let queued = backend
        .submit_startup_pack(make_sub("stop-queued-3", src3.clone()))
        .unwrap();
    assert_eq!(
        queued.phase(),
        crate::backend::cache::StartupPackPhase::Queued
    );

    // Dropping the backend invokes stop() (production path outside test shutdown);
    // queued and running handles must all reach Canceled without hanging.
    drop(backend);

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), queued.wait_terminal())
            .await
            .expect("queued startup pack must transition to Canceled on stop()"),
        crate::backend::cache::StartupPackPhase::Canceled
    );
    assert_eq!(src3.calls(0), 0, "queued task must not run after stop()");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), h1.wait_terminal())
            .await
            .expect("running startup pack 1 must transition to Canceled on stop()"),
        crate::backend::cache::StartupPackPhase::Canceled
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), h2.wait_terminal())
            .await
            .expect("running startup pack 2 must transition to Canceled on stop()"),
        crate::backend::cache::StartupPackPhase::Canceled
    );
}

#[tokio::test]
async fn test_dropping_backend_clone_does_not_stop_background_downloads() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    drop(backend.clone());

    let payload = vec![41u8; 4096];
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    let file = backend
        .open_file_with_source_size("clone-drop", source, payload.len() as u64)
        .await
        .expect("open cached file");
    backend
        .submit_bk_download(file.clone(), background_config(), None)
        .expect("submit after clone drop");

    wait_cached(file.as_ref(), 0, payload.len()).await;
    assert_eq!(
        file.read_at(0, payload.len())
            .await
            .expect("cached read")
            .as_ref(),
        payload.as_slice()
    );
}

#[tokio::test]
async fn test_shutdown_can_resume_after_first_waiter_is_aborted() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![42u8; 4096], 4096));
    let file = backend
        .open_file_with_source_size("abort-shutdown", source, 4096)
        .await
        .expect("open cached file");
    let mut config = background_config();
    config.delay = 3600;
    backend
        .submit_bk_download(file, config, None)
        .expect("submit delayed task");

    let first_backend = backend.clone();
    let first = tokio::spawn(async move {
        first_backend.shutdown_bk_downloads().await;
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !backend.bk_download_closed() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first shutdown caller must become the drain leader");
    assert!(!first.is_finished(), "delayed task must keep drain pending");
    first.abort();
    let _ = first.await;

    tokio::time::timeout(Duration::from_secs(2), backend.shutdown_bk_downloads())
        .await
        .expect("a later shutdown caller must finish the abandoned drain");
}

#[tokio::test]
async fn test_cache_hit_after_first_read() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");

    let payload: Vec<u8> = (0..2048).map(|x| (x % 251) as u8).collect();
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("cache-hit", src.clone())
        .await
        .expect("open cached file");

    let first = file.read_at(100, 120).await.expect("first read");
    let second = file.read_at(100, 120).await.expect("second read");
    assert_eq!(first, second);
    assert_eq!(src.read_calls(), 1);

    let stats = backend.stats();
    assert!(stats.hits > 0);
    assert!(stats.misses > 0);
}

#[tokio::test]
async fn test_cache_persistence_reload() {
    let tmp = tempdir().expect("create tempdir");
    let payload: Vec<u8> = (0..1024).map(|x| (x % 127) as u8).collect();

    {
        let backend = FileCacheBackend::with_options(test_options(tmp.path()))
            .await
            .expect("backend init");
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("persist-key", src.clone())
            .await
            .expect("open cached file");
        let _ = file.read_at(0, 128).await.expect("populate cache");
        assert_eq!(src.read_calls(), 1);
        // Checkpoint writes meta.bin with crash-safe ordering.
        if let Some(entry) = backend.get_cache_entry(&super::cache_key_digest("persist-key")) {
            entry.checkpoint().await.expect("checkpoint");
        }
    }

    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend 2");
    let src2 = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file2 = backend
        .open_file("persist-key", src2.clone())
        .await
        .expect("open cached file 2");
    let got = file2.read_at(0, 128).await.expect("read cached");
    assert_eq!(got.as_ref(), &payload[..128]);
    assert_eq!(src2.read_calls(), 0);
}

#[tokio::test]
async fn test_load_from_disk_preserves_premerged_index_dir() {
    let tmp = tempdir().expect("create tempdir");
    let reserved = tmp.path().join(crate::lsmt::file::PREMERGED_INDEX_DIR);
    std::fs::create_dir_all(&reserved).expect("create premerged-index dir");
    let artifact = reserved.join("deadbeef.pmidx");
    std::fs::write(&artifact, b"pmidx-bytes").expect("write artifact");

    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend init");
    drop(backend);

    assert!(
        artifact.try_exists().expect("stat artifact"),
        "recovery must not remove the premerged-index artifact cache"
    );
}

#[tokio::test]
async fn test_inflight_refill_dedup() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");

    let payload: Vec<u8> = (0..1024).map(|x| (x % 211) as u8).collect();
    let src = Arc::new(MockSource::new(payload.clone(), Duration::from_millis(100)));
    let file = backend
        .open_file("dedup-key", src.clone())
        .await
        .expect("open cached file");

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let f = file.clone();
        tasks.push(tokio::spawn(async move { f.read_at(32, 96).await }));
    }
    for task in tasks {
        let got = task.await.expect("join task").expect("read result");
        assert_eq!(got.len(), 96);
    }
    assert_eq!(src.read_calls(), 1);
}

#[tokio::test]
async fn test_inflight_refill_overlap_serialized() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");

    let payload: Vec<u8> = (0..2048).map(|x| (x % 197) as u8).collect();
    let src = Arc::new(MockSource::new(payload, Duration::from_millis(120)));
    let file = backend
        .open_file("overlap-key", src.clone())
        .await
        .expect("open cached file");

    let a = {
        let f = file.clone();
        tokio::spawn(async move { f.read_at(192, 128).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let b = {
        let f = file.clone();
        tokio::spawn(async move { f.read_at(0, 64).await })
    };
    let _ = a.await.expect("join a").expect("read a");
    let _ = b.await.expect("join b").expect("read b");

    // Overlap refill ranges should be serialized by waker-based dedup.
    assert_eq!(src.read_calls(), 1);
}

#[tokio::test]
async fn test_lru_eviction() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 12 * 1024; // hold two 4KiB cache blocks without immediate eviction
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let data_a = vec![1u8; 4096];
    let data_b = vec![2u8; 4096];
    let data_c = vec![3u8; 4096];

    {
        let a = Arc::new(MockSource::new(data_a.clone(), Duration::ZERO));
        let f = backend
            .open_file("key-a", a.clone())
            .await
            .expect("open key-a");
        let _ = f.read_at(0, 4096).await.expect("read key-a");
        assert_eq!(a.read_calls(), 1);
    }
    {
        let b = Arc::new(MockSource::new(data_b.clone(), Duration::ZERO));
        let f = backend
            .open_file("key-b", b.clone())
            .await
            .expect("open key-b");
        let _ = f.read_at(0, 4096).await.expect("read key-b");
        assert_eq!(b.read_calls(), 1);
    }
    {
        let c = Arc::new(MockSource::new(data_c.clone(), Duration::ZERO));
        let f = backend
            .open_file("key-c", c.clone())
            .await
            .expect("open key-c");
        let _ = f.read_at(0, 4096).await.expect("read key-c");
        assert_eq!(c.read_calls(), 1);
    }

    let a2 = Arc::new(MockSource::new(data_a.clone(), Duration::ZERO));
    let f = backend
        .open_file("key-a", a2.clone())
        .await
        .expect("reopen key-a");
    let _ = f.read_at(0, 4096).await.expect("read key-a again");
    assert_eq!(a2.read_calls(), 1);
}

#[tokio::test]
async fn test_no_checkpoint_means_cold_restart() {
    let tmp = tempdir().expect("create tempdir");
    let payload: Vec<u8> = (0..1024).map(|x| (x % 127) as u8).collect();

    {
        let backend = FileCacheBackend::with_options(test_options(tmp.path()))
            .await
            .expect("backend init");
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("nocheckpoint-key", src.clone())
            .await
            .expect("open cached file");
        let _ = file.read_at(0, 128).await.expect("populate cache");
        assert_eq!(src.read_calls(), 1);
        // Drop without checkpoint → no meta.bin persisted.
    }

    // Reload should treat entries as cold (no meta.bin).
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend 2");
    let src2 = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file2 = backend
        .open_file("nocheckpoint-key", src2.clone())
        .await
        .expect("open cached file 2");
    let got = file2
        .read_at(0, 128)
        .await
        .expect("read after cold restart");
    assert_eq!(got.as_ref(), &payload[..128]);
    // Source must be called again because no checkpoint was done.
    assert_eq!(src2.read_calls(), 1);
}

#[tokio::test]
async fn test_checkpoint_preserves_cache() {
    let tmp = tempdir().expect("create tempdir");
    let payload: Vec<u8> = (0..4096).map(|x| (x % 127) as u8).collect();

    {
        let backend = FileCacheBackend::with_options(test_options(tmp.path()))
            .await
            .expect("backend init");
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("checkpoint-key", src.clone())
            .await
            .expect("open cached file");
        let _ = file.read_at(0, 4096).await.expect("populate cache");
        assert_eq!(src.read_calls(), 1);
        // Checkpoint with crash-safe ordering: fsync data, write meta.bin.
        if let Some(entry) = backend.get_cache_entry(&super::cache_key_digest("checkpoint-key")) {
            entry.checkpoint().await.expect("checkpoint");
        }
    }

    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend 2");
    let src2 = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file2 = backend
        .open_file("checkpoint-key", src2.clone())
        .await
        .expect("open cached file 2");
    let got = file2.read_at(0, 4096).await.expect("read after checkpoint");
    assert_eq!(got.as_ref(), &payload[..4096]);
    // No source calls needed — cache is warm from checkpoint.
    assert_eq!(src2.read_calls(), 0);
}

#[tokio::test]
async fn test_open_entry_is_not_removed_by_eviction() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 6 * 1024;
    opt.block_size = 4096;
    // Open-entry block eviction disabled: capacity eviction must skip open
    // entries entirely (the pre-existing behavior).
    opt.open_evict_idle = std::time::Duration::ZERO;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload_a = uniform_char_random_data(8192, 0xaaa1);
    let payload_b = uniform_char_random_data(8192, 0xbbb2);
    let src_a = Arc::new(MockSource::new(payload_a.clone(), Duration::ZERO));
    let src_b = Arc::new(MockSource::new(payload_b.clone(), Duration::ZERO));

    let file_a = backend
        .open_file("open-a", src_a.clone())
        .await
        .expect("open a");
    let file_b = backend
        .open_file("open-b", src_b.clone())
        .await
        .expect("open b");

    let _ = file_a.read_at(0, 4096).await.expect("fill a");
    let _ = file_b.read_at(0, 4096).await.expect("fill b");
    assert_eq!(src_a.read_calls(), 1);
    assert_eq!(src_b.read_calls(), 1);

    let a_stats = backend.file_stats("open-a").expect("stats for a");
    // Capacity eviction must skip open entries, so A's cached block remains present.
    assert_eq!(a_stats.bytes_used, 4096);

    let reread = file_a
        .read_at(0, 4096)
        .await
        .expect("reread a after eviction");
    assert_eq!(reread.as_ref(), &payload_a[..4096]);
    // The reread should hit A's cache instead of refilling from the source.
    assert_eq!(src_a.read_calls(), 1);
}

#[tokio::test]
async fn test_closed_entry_is_removed_by_evict_size() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 32 * 4096;
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(4096, 0xccc3);
    {
        let src = Arc::new(MockSource::new(payload, Duration::ZERO));
        let file = backend
            .open_file("closed-entry", src)
            .await
            .expect("open cached file");
        let _ = file.read_at(0, 4096).await.expect("fill cache");
    }

    let cache_id = super::cache_key_digest("closed-entry");
    assert!(backend.get_cache_entry(&cache_id).is_some());

    let evicted = backend.evict_by_size(4096).await.expect("evict by size");
    assert_eq!(evicted, 4096);
    assert!(backend.get_cache_entry(&cache_id).is_none());
}

// Ported from C++ RoCachedFs.Basic (commonTest(false, false, false)).
#[tokio::test]
async fn test_ro_cached_fs_basic() {
    let tmp = tempdir().expect("create tempdir");
    let src_path = tmp.path().join("file_1");
    let page_size = 4 * 1024usize;
    let aligned_size = page_size * 1024; // 4MiB, lighter than C++ 64MiB for CI speed.
    let unaligned_len = 750usize;
    let payload = uniform_char_random_data(aligned_size + unaligned_len, 1213);
    write_local_file(&src_path, &payload)
        .await
        .expect("write source");

    let source = Arc::new(LocalFile::open_ro(&src_path).expect("open source"));
    let mut opt = test_options(tmp.path());
    opt.block_size = 1024 * 1024;
    opt.capacity_bytes = 512 * 1024 * 1024;
    let backend = FileCacheBackend::with_options(opt)
        .await
        .expect("create backend");
    let cached = backend
        .open_file("/testDir/file_1", source)
        .await
        .expect("open cached file");

    let last_offset = aligned_size as u64;
    let got = cached
        .read_at(last_offset, page_size)
        .await
        .expect("read tail");
    assert_eq!(got.len(), unaligned_len);
    assert_eq!(
        got.as_ref(),
        &payload[aligned_size..aligned_size + unaligned_len]
    );
    let got_again = cached
        .read_at(last_offset, page_size)
        .await
        .expect("read tail again");
    assert_eq!(got_again, got);

    let mixed_offset = (aligned_size - 2 * page_size) as u64;
    let mixed = cached
        .read_at(mixed_offset, page_size * 4)
        .await
        .expect("read mixed range");
    let mixed_len = 2 * page_size + unaligned_len;
    assert_eq!(mixed.len(), mixed_len);
    assert_eq!(
        mixed.as_ref(),
        &payload[(aligned_size - 2 * page_size)..(aligned_size - 2 * page_size + mixed_len)]
    );
    let mixed_again = cached
        .read_at(mixed_offset, page_size * 4)
        .await
        .expect("read mixed range again");
    assert_eq!(mixed_again, mixed);

    for i in 0..5usize {
        let off = i * page_size;
        let got = cached
            .read_at(off as u64, page_size)
            .await
            .expect("sequential read");
        assert_eq!(got.as_ref(), &payload[off..off + page_size]);
    }

    let mut rng = StdRng::seed_from_u64(1213);
    for i in 0..2048usize {
        let off = rng.random_range(0..=(payload.len() + page_size));
        let mut size = rng.random_range(0..=(8 * page_size));
        if off >= payload.len() {
            size = 0;
        } else {
            size = size.min(payload.len() - off);
        }
        let got = cached.read_at(off as u64, size).await.expect("random read");
        assert_eq!(got.len(), size, "iteration {i}, off {off}, size {size}");
        if off >= payload.len() {
            assert!(got.is_empty());
        } else {
            assert_eq!(got.as_ref(), &payload[off..off + size]);
        }
    }

    let small_path = tmp.path().join("small");
    let small_payload = uniform_char_random_data(102, 1214);
    write_local_file(&small_path, &small_payload)
        .await
        .expect("write small source");
    let small_source = Arc::new(LocalFile::open_ro(&small_path).expect("open small"));
    let small_cached = backend
        .open_file("/testDir/small", small_source)
        .await
        .expect("open small cached");
    let small_read_1 = small_cached
        .read_at(0, page_size)
        .await
        .expect("read small first");
    let small_read_2 = small_cached
        .read_at(0, page_size)
        .await
        .expect("read small second");
    assert_eq!(small_read_1.as_ref(), small_payload.as_slice());
    assert_eq!(small_read_2.as_ref(), small_payload.as_slice());

    let refill_path = tmp.path().join("refill");
    let refill_payload = uniform_char_random_data(4097, 1215);
    write_local_file(&refill_path, &refill_payload)
        .await
        .expect("write refill source");
    let refill_source = Arc::new(LocalFile::open_ro(&refill_path).expect("open refill"));
    let refill_cached = backend
        .open_file("/testDir/refill", refill_source)
        .await
        .expect("open refill cached");
    let first_page = refill_cached
        .read_at(0, page_size)
        .await
        .expect("read first page");
    assert_eq!(first_page.as_ref(), &refill_payload[..page_size]);
    let full = refill_cached
        .read_at(0, page_size * 2)
        .await
        .expect("read full refill");
    assert_eq!(full.as_ref(), refill_payload.as_slice());

    // Cached read results hold a read permit on the entry's refill/eviction
    // barrier for their lifetime; release them before evicting the entry.
    drop((got, got_again, mixed, mixed_again));

    // Ported from C++ commonTest refill(2) + fadvise(POSIX_FADV_WILLNEED).
    cached.evict_all().await.expect("evict all");
    assert_eq!(
        cached
            .refill_range(page_size as u64, page_size * 2)
            .await
            .expect("refill range"),
        page_size * 2
    );
    let cache_only = backend
        .open_cache_only("/testDir/file_1", payload.len() as u64)
        .await
        .expect("open cache-only on same key");
    let prefetched = cache_only
        .read_at(page_size as u64, page_size * 2)
        .await
        .expect("read prefetched from cache-only");
    assert_eq!(prefetched.as_ref(), &payload[page_size..page_size * 3]);
    // Same as above: release the read permit held by the cached read result
    // before evicting the entry.
    drop(prefetched);

    cached
        .fadvise(234, (5000 * page_size) as u64, CacheAdvice::WillNeed)
        .await
        .expect("fadvise large prefetch");
    cached
        .fadvise(
            (aligned_size - page_size) as u64,
            (5000 * page_size) as u64,
            CacheAdvice::WillNeed,
        )
        .await
        .expect("fadvise tail prefetch");

    // Ported from C++ commonTest refill(3): refill from user buffer.
    cache_only.evict_all().await.expect("evict cache-only");
    let first_page = &payload[..page_size];
    assert_eq!(
        cache_only
            .refill_from_slice(0, first_page)
            .await
            .expect("manual refill first page"),
        page_size
    );
    let first_read = cache_only
        .read_at(0, page_size)
        .await
        .expect("read manual refill first page");
    assert_eq!(first_read.as_ref(), first_page);

    let tail_offset = aligned_size - page_size;
    let tail_len = page_size + unaligned_len;
    let tail = &payload[tail_offset..tail_offset + tail_len];
    assert_eq!(
        cache_only
            .refill_from_slice(tail_offset as u64, tail)
            .await
            .expect("manual refill tail"),
        tail.len()
    );
    let tail_read = cache_only
        .read_at(tail_offset as u64, page_size * 3)
        .await
        .expect("read manual refill tail");
    assert_eq!(tail_read.as_ref(), tail);
}

// Ported from C++ RoCachedFs.BasicCacheFull (commonTest(true, false, false)).
#[tokio::test]
async fn test_ro_cached_fs_basic_cache_full() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4 * 1024;
    opt.capacity_bytes = 0; // simulate cache full / disabled writes to cache
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(128 * 1024, 1216);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let cached = backend
        .open_file("/testDir/file_1", src.clone())
        .await
        .expect("open cached");

    let a = cached.read_at(4096, 8192).await.expect("read first");
    let b = cached.read_at(4096, 8192).await.expect("read second");
    assert_eq!(a, b);
    assert_eq!(src.read_calls(), 4);

    let stats = backend.stats();
    assert_eq!(stats.refills, 0);
    assert_eq!(stats.hits, 0);
    assert!(stats.misses >= 4);
}

// Ported from C++ RoCachedFs.CacheWithOutSrcFile:
// use cache-only mode to mirror srcFs==nullptr behavior.
#[tokio::test]
async fn test_ro_cached_fs_cache_without_src_file() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    const BLOCK_SIZE: usize = 256 * 1024;
    opt.block_size = BLOCK_SIZE as u64;
    opt.capacity_bytes = 512 * 1024 * 1024;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let cached1 = backend
        .open_cache_only("/testDir/file_1", 1024 * 1024)
        .await
        .expect("open cached file_1");

    let buf = vec![b'a'; BLOCK_SIZE];
    assert_eq!(
        cached1
            .write_at(BLOCK_SIZE as u64, &buf)
            .await
            .expect("write at offset"),
        BLOCK_SIZE,
    );
    let got_half = cached1
        .read_at(BLOCK_SIZE as u64, BLOCK_SIZE / 2)
        .await
        .expect("read half");
    assert_eq!(got_half.as_ref(), &buf[..BLOCK_SIZE / 2]);
    let err = cached1
        .read_at(0, BLOCK_SIZE)
        .await
        .expect_err("read hole should fail");
    assert_err_contains(&err, "cache miss without source file");

    let cached2 = backend
        .open_cache_only("/testDir/file_2", 1024 * 1024)
        .await
        .expect("open cached file_2");
    assert_eq!(
        cached2.write_at(0, &buf).await.expect("write 0"),
        BLOCK_SIZE
    );
    assert_eq!(
        cached2
            .write_at(BLOCK_SIZE as u64, &buf)
            .await
            .expect("write len"),
        BLOCK_SIZE
    );
    let r0 = cached2
        .read_at(0, BLOCK_SIZE)
        .await
        .expect("read first chunk");
    let r1 = cached2
        .read_at(BLOCK_SIZE as u64, BLOCK_SIZE)
        .await
        .expect("read second chunk");
    let err = cached2
        .read_at((BLOCK_SIZE * 2) as u64, BLOCK_SIZE)
        .await
        .expect_err("read hole should fail");
    assert_eq!(r0.as_ref(), buf.as_slice());
    assert_eq!(r1.as_ref(), buf.as_slice());
    assert_err_contains(&err, "cache miss without source file");
}

// Ported from C++ RoCachedFS.xattr.
#[tokio::test]
async fn test_ro_cached_fs_xattr() {
    let tmp = tempdir().expect("create tempdir");
    let path = tmp.path().join("filexattr");
    let payload = b"xattr-payload";
    write_local_file(&path, payload)
        .await
        .expect("write source");

    let path_c = CString::new(path.as_os_str().as_bytes()).expect("path cstr");
    let name = CString::new("user.testxattr").expect("name cstr");
    let value = b"yes";

    // Set the attribute out of band so the cached-fs layer has a real one to
    // read back. Going through `crate::sys` rather than raw libc keeps this
    // portable and drops the `unsafe` block.
    if let Err(err) = sys::setxattr(&path_c, &name, value, 0) {
        let sys::SysError::Errno(errno) = err else {
            panic!("setxattr failed: {err}");
        };
        // Compared rather than matched: `ENOTSUP` and `EOPNOTSUPP` share a value
        // on Linux, so listing both as match arms would be an unreachable arm
        // there while still being two distinct codes elsewhere.
        if errno == Errno::ENOTSUP || errno == Errno::EOPNOTSUPP {
            // This filesystem has no xattr support; nothing to exercise.
            return;
        }
        panic!("setxattr failed: {errno}");
    }

    let got = sys::getxattr(&path_c, &name).expect("getxattr");
    assert_eq!(got, value);

    sys::removexattr(&path_c, &name).expect("removexattr");

    let source = Arc::new(LocalFile::open_rw(&path, false).expect("open source"));
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let cached = backend
        .open_file("/filexattr", source)
        .await
        .expect("open cached");
    let got = cached.read_at(0, payload.len()).await.expect("cached read");
    assert_eq!(got.as_ref(), payload);

    let fname = "user.cachedxattr";
    let fvalue = b"cached-yes";
    if let Err(err) = cached.fsetxattr(fname, fvalue, 0).await {
        let unsupported = err_is_errno(&err, Errno::ENOTSUP)
            || (libc::EOPNOTSUPP != libc::ENOTSUP && err_is_errno(&err, Errno::EOPNOTSUPP));
        if unsupported {
            return;
        }
        panic!("fsetxattr failed: {err}");
    }
    let names = cached.flistxattr().await.expect("flistxattr");
    assert!(names.iter().any(|n| n == fname));
    let got = cached.fgetxattr(fname).await.expect("fgetxattr");
    assert_eq!(got.as_slice(), fvalue);
    cached.fremovexattr(fname).await.expect("fremovexattr");
}

// Ported from C++ CachedFS.write_while_full.
#[tokio::test]
async fn test_cached_fs_write_while_full() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 64 * 1024;
    opt.capacity_bytes = 1024 * 1024; // intentionally tiny
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = Arc::new(uniform_char_random_data(32 * 1024 * 1024, 1217));
    let source = Arc::new(MockSource::new(payload.to_vec(), Duration::ZERO));
    let cached = backend
        .open_file("/huge", source)
        .await
        .expect("open cached");

    let mut handles = Vec::new();
    for worker_id in 0..2u64 {
        let file = cached.clone();
        let expected = payload.clone();
        handles.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(0x5eed + worker_id);
            let chunk = 256 * 1024usize;
            for _ in 0..64usize {
                let max_off = expected.len().saturating_sub(chunk);
                let off = if max_off == 0 {
                    0
                } else {
                    rng.random_range(0..=max_off)
                };
                let got = file
                    .read_at(off as u64, chunk)
                    .await
                    .expect("concurrent read");
                assert_eq!(got.as_ref(), &expected[off..off + chunk]);
                let _ = file.evict_all().await;
                tokio::task::yield_now().await;
            }
        }));
    }
    for h in handles {
        h.await.expect("join worker");
    }
}

// Ported from C++ CachedFS.fn_trans_func.
#[tokio::test]
async fn test_cached_fs_fn_trans_func() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4 * 1024;
    opt.capacity_bytes = 32 * 1024 * 1024;
    let trans: CacheFnTransFunc = Arc::new(|src: &str| {
        src.find("/sha256:")
            .map(|idx| src[idx..].to_string())
            .filter(|s| !s.is_empty())
    });
    let backend = FileCacheBackend::with_options_and_trans_func(opt, Some(trans))
        .await
        .expect("backend");

    let payload = uniform_char_random_data(1024, 1218);
    let src_a = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let src_b = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));

    let f1 = backend
        .open_src_name_with_flags("/path_aaa/sha256:test", src_a.clone(), 0)
        .await
        .expect("open file a");
    let a = f1.read_at(0, 1024).await.expect("read a");
    assert_eq!(src_a.read_calls(), 1);

    let f2 = backend
        .open_src_name_with_flags("/path_bbb/sha256:test", src_b.clone(), 0)
        .await
        .expect("open file b");
    let b = f2.read_at(0, 1024).await.expect("read b");
    assert_eq!(a, b);
    assert_eq!(src_b.read_calls(), 0);

    let stats = backend.stats();
    assert_eq!(stats.entries, 1);
    assert!(backend
        .file_stats_by_src_name("/path_aaa/sha256:test")
        .is_some());
}

#[tokio::test]
async fn test_cache_pool_style_rename_and_evict() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4 * 1024;
    opt.capacity_bytes = 32 * 1024 * 1024;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(8192, 1220);
    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("/cache/old", src.clone())
            .await
            .expect("open old");
        let _ = file.read_at(0, 4096).await.expect("populate old cache");
    }
    assert!(backend.file_stats("/cache/old").is_some());

    backend
        .rename_store_key("/cache/old", "/cache/new")
        .await
        .expect("rename cache key");
    assert!(backend.file_stats("/cache/old").is_none());
    assert!(backend.file_stats("/cache/new").is_some());

    let cache_only = backend
        .open_cache_only("/cache/new", payload.len() as u64)
        .await
        .expect("open renamed cache entry");
    let got = cache_only
        .read_at(0, 4096)
        .await
        .expect("read renamed cache");
    assert_eq!(got.as_ref(), &payload[..4096]);
    // The read result holds a read permit on the entry's barrier; release it
    // before the entry is evicted below.
    drop(got);
    drop(cache_only);

    backend
        .evict_store_key("/cache/new")
        .await
        .expect("evict renamed key");
    assert!(backend.file_stats("/cache/new").is_none());

    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_src_name_with_flags("/test/evict-src", src.clone(), 0)
            .await
            .expect("open src-name key");
        let _ = file.read_at(0, 1024).await.expect("populate src-name");
    }
    assert!(backend.file_stats_by_src_name("/test/evict-src").is_some());
    backend
        .evict_src_name("/test/evict-src")
        .await
        .expect("evict src-name");
    assert!(backend.file_stats_by_src_name("/test/evict-src").is_none());

    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("/cache/global-a", src.clone())
            .await
            .expect("open global a");
        let _ = file.read_at(0, 1024).await.expect("populate global a");
    }
    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let file = backend
            .open_file("/cache/global-b", src.clone())
            .await
            .expect("open global b");
        let _ = file.read_at(0, 1024).await.expect("populate global b");
    }
    assert!(backend.stats().entries >= 2);
    backend.evict_global().await.expect("evict global");
    assert_eq!(backend.stats().entries, 0);
}

#[tokio::test]
async fn test_cache_only_read_flags_semantics() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let payload = uniform_char_random_data(8192, 1221);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file_with_flags("flags-key", src, O_CACHE_ONLY)
        .await
        .expect("open with cache-only flag");

    // With mmap-based cache, source_size is known at open time (queried from
    // source), so a cache-only read on uncached blocks returns NotFound
    // instead of empty bytes.
    let miss = file.read_at_with_flags(0, 4096, RW_V2_CACHE_ONLY).await;
    assert!(miss.is_err());

    // Write to cache and then cache-only read should hit.
    assert_eq!(
        file.write_at_with_flags(0, &payload[..4096], 0)
            .await
            .expect("write cache"),
        4096
    );
    let hit = file
        .read_at_with_flags(0, 4096, RW_V2_CACHE_ONLY)
        .await
        .expect("cache-only read hit");
    assert_eq!(hit.as_ref(), &payload[..4096]);
}

#[tokio::test]
async fn test_write_alignment_semantics() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("align-key", 16 * 1024)
        .await
        .expect("open cache-only");

    let bad_off = file
        .write_at(1, &[1u8; 4096])
        .await
        .expect_err("unaligned offset should fail");
    assert_err_contains(&bad_off, "not aligned");

    let bad_size = file
        .write_at(4 * 1024, &[2u8; 1234])
        .await
        .expect_err("unaligned size before eof should fail");
    assert_err_contains(&bad_size, "not aligned");

    // NOTE: ftruncate to grow beyond the initial mmap region is not
    // supported with the mmap-based cache (source_size is fixed at
    // creation). The write-past-boundary test case has been removed.
}

#[tokio::test]
async fn test_source_backed_write_updates_cache_not_source() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");

    let origin = vec![0x5au8; 8192];
    let patch = vec![0x9cu8; 4096];
    let src = Arc::new(MockSource::new(origin.clone(), Duration::ZERO));
    let file = backend
        .open_file("src-write-key", src.clone())
        .await
        .expect("open cached file");

    assert_eq!(
        file.write_at(0, &patch).await.expect("write cache"),
        patch.len()
    );

    let cached = file.read_at(0, 4096).await.expect("read cached");
    assert_eq!(cached.as_ref(), patch.as_slice());

    // Source remains unchanged.
    let source_bytes = src.read_at(0, 4096).await.expect("read source");
    assert_eq!(source_bytes.as_ref(), &origin[..4096]);
}

#[tokio::test]
async fn test_cached_file_set_source_and_query_semantics() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(8192, 1222);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("/set-source/query", src.clone())
        .await
        .expect("open cached");

    let miss = file.query(0, 64).await.expect("query before fill");
    assert!(miss > 0);
    let _ = file.read_at(0, 64).await.expect("fill by read");
    let hit = file.query(0, 64).await.expect("query after fill");
    assert_eq!(hit, 0);

    let source = file.get_source().expect("has source");
    file.set_source(None);
    let _ = file.read_at(0, 64).await.expect("read from cache-only hit");
    let err = file
        .read_at(4096, 64)
        .await
        .expect_err("cache miss without source should fail");
    assert_err_contains(&err, "cache miss without source file");

    file.set_source(Some(source));
    let _ = file
        .read_at(4096, 64)
        .await
        .expect("read after reattach source");
}

#[tokio::test]
async fn test_cache_pool_controls_stat_list_and_evict_size() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    opt.capacity_bytes = 32 * 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(16 * 1024, 1223);
    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let f = backend
            .open_file("/pool/a", src.clone())
            .await
            .expect("open a");
        let _ = f.read_at(0, 4096).await.expect("fill a");
    }
    {
        let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
        let f = backend
            .open_file("/pool/b", src.clone())
            .await
            .expect("open b");
        let _ = f.read_at(0, 4096).await.expect("fill b");
    }

    let list = backend
        .list("/pool", CacheListType::All, None, 10)
        .expect("list");
    assert_eq!(list.len(), 2);

    let before = backend.stat_path(None).expect("global stat");
    assert!(before.used_size > 0);
    let evicted = backend.evict_by_size(4096).await.expect("evict by size");
    assert!(evicted >= 4096);
    let after = backend.stat_path(None).expect("global stat after evict");
    assert!(after.evict_user >= evicted);
    assert!(after.used_size <= before.used_size);

    let unsupported = backend
        .set_quota("/pool", 1024 * 1024)
        .await
        .expect_err("set_quota unsupported");
    assert_err_contains(&unsupported, "set_quota is not supported");
    let unsupported = backend.resize(1, 0).await.expect_err("resize unsupported");
    assert_err_contains(&unsupported, "resize is not supported");
}

#[tokio::test]
async fn test_mmap_capacity_initial_limit_and_growth_are_shared() {
    let tmp = tempdir().expect("create tempdir");
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let mut options = test_options(tmp.path());
    options.mmap_capacity_bytes = page;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    assert_eq!(backend.mmap_capacity_bytes(), page);
    // Allocation is allowed above the limit; it is an asynchronous GC policy.
    let a = backend
        .open_cache_only("grow-map-a", page)
        .await
        .expect("open a");
    let b = backend
        .open_cache_only("grow-map-b", page)
        .await
        .expect("open b");
    assert_eq!(backend.stats().mmap_bytes, 2 * page);
    let clone = backend.clone();
    clone.set_mmap_capacity_bytes(4 * page);
    assert_eq!(backend.mmap_capacity_bytes(), 4 * page);
    drop(a);
    drop(b);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().entries, 2);
    assert_eq!(backend.stats().mmap_bytes, 2 * page);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_mmap_capacity_background_gc_reclaims_empty_entries_by_lru() {
    let tmp = tempdir().expect("create tempdir");
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    assert_eq!(backend.mmap_capacity_bytes(), 32 * 1024 * GIB);
    let open = backend
        .open_cache_only("open-map", page)
        .await
        .expect("open");
    for (key, age) in [("old-empty-map", 1), ("new-empty-map", 2)] {
        drop(
            backend
                .open_cache_only(key, page)
                .await
                .expect("empty mapping"),
        );
        backend
            .get_cache_entry(&super::cache_key_digest(key))
            .unwrap()
            .last_access_nanos
            .store(age, Ordering::Relaxed);
    }
    assert_eq!(backend.stats().bytes_used, 0);
    assert_eq!(backend.stats().mmap_bytes, 3 * page);
    backend.set_mmap_capacity_bytes(3 * page);
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.stats().mmap_bytes != 2 * page {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("periodic mmap GC");
    assert!(backend.file_stats("old-empty-map").is_none());
    assert!(backend.file_stats("new-empty-map").is_some());
    assert!(backend.file_stats("open-map").is_some());

    backend.set_mmap_capacity_bytes(0);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().mmap_bytes, page);
    // Filling an existing mapping consumes no more VA, even above the mmap limit.
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
    open.refill_from_slice(0, &vec![0x5a; page as usize])
        .await
        .expect("fill open mapping");
    assert_eq!(backend.stats().mmap_bytes, page);
    drop(open);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().mmap_bytes, 0);
}

#[tokio::test]
async fn test_mmap_capacity_gc_satisfies_disk_and_mapping_targets() {
    let tmp = tempdir().expect("create tempdir");
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let mut options = test_options(tmp.path());
    options.block_size = page;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let large = backend
        .open_cache_only("large-empty", 4 * page)
        .await
        .expect("large mapping");
    let empty = backend
        .open_cache_only("small-empty", page)
        .await
        .expect("empty mapping");
    let a = backend
        .open_cache_only("data-a", page)
        .await
        .expect("open a");
    let b = backend
        .open_cache_only("data-b", page)
        .await
        .expect("open b");
    a.refill_from_slice(0, &vec![1; page as usize])
        .await
        .expect("fill a");
    b.refill_from_slice(0, &vec![2; page as usize])
        .await
        .expect("fill b");
    backend.set_capacity_bytes(page);
    backend.set_mmap_capacity_bytes(4 * page);
    drop((large, empty, a, b));
    for (key, age) in [
        ("large-empty", 1),
        ("small-empty", 2),
        ("data-a", 3),
        ("data-b", 4),
    ] {
        backend
            .get_cache_entry(&super::cache_key_digest(key))
            .unwrap()
            .last_access_nanos
            .store(age, Ordering::Relaxed);
    }
    backend.eviction_inner().await;
    // An overlapping periodic pass may own an entry whose I/O is still pending.
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.stats().bytes_used != 0 || backend.stats().mmap_bytes > page {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both GC targets settle");
    // Removing the large mapping alone satisfies VA pressure, but disk
    // pressure still requires both data entries to go. The shared idle LRU
    // may also remove the small empty entry while satisfying the disk target.
    assert!(backend.file_stats("large-empty").is_none());
    assert!(backend.file_stats("data-a").is_none());
    assert!(backend.file_stats("data-b").is_none());
    assert_eq!(backend.stats().bytes_used, 0);
    assert!(backend.stats().mmap_bytes <= page);
}

#[tokio::test]
async fn test_mmap_capacity_disk_gc_also_reclaims_empty_entries() {
    let tmp = tempdir().expect("create tempdir");
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    drop(
        backend
            .open_cache_only("empty-without-va-pressure", page)
            .await
            .expect("empty mapping"),
    );
    let data = backend
        .open_cache_only("disk-pressure", page)
        .await
        .expect("data mapping");
    data.refill_from_slice(0, &vec![0x5a; page as usize])
        .await
        .expect("fill");
    backend.set_capacity_bytes(0);
    drop(data);
    // An empty entry can be visited before a data-bearing one. It contributes
    // zero disk bytes, so eviction must continue until the data target is met.
    for (key, age) in [("empty-without-va-pressure", 1), ("disk-pressure", 2)] {
        backend
            .get_cache_entry(&super::cache_key_digest(key))
            .unwrap()
            .last_access_nanos
            .store(age, Ordering::Relaxed);
    }
    backend.eviction_inner().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.stats().bytes_used != 0 || backend.stats().mmap_bytes != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disk-only GC settles");
    assert!(backend.file_stats("disk-pressure").is_none());
    assert!(backend.file_stats("empty-without-va-pressure").is_none());
}

#[tokio::test]
async fn test_mmap_capacity_gc_preserves_inflight_refills() {
    let tmp = tempdir().expect("create tempdir");
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let mut options = test_options(tmp.path());
    options.mmap_capacity_bytes = 0;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("refilling", page)
        .await
        .expect("open");
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("refilling"))
        .unwrap();
    assert!(matches!(
        entry.acquire_refill(0).await,
        super::full_file_cache::cache_entry::AcquireRefillResult::ShouldLoad
    ));
    drop(file);
    assert_eq!(entry.open_count.load(Ordering::SeqCst), 0);
    backend.eviction_inner().await;
    assert!(backend.file_stats("refilling").is_some());
    assert_eq!(backend.stats().mmap_bytes, page);
    entry.finish_refill(0);
    drop(entry);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().mmap_bytes, 0);
}

#[tokio::test]
async fn test_mmap_capacity_applies_to_restored_idle_entries() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    {
        let backend = FileCacheBackend::with_options(options.clone())
            .await
            .expect("backend");
        let file = backend
            .open_cache_only("restored-idle", 4096)
            .await
            .expect("open");
        file.sync().await.expect("persist entry");
    }
    options.mmap_capacity_bytes = 0;
    let restored = FileCacheBackend::with_options(options)
        .await
        .expect("restore");
    assert_eq!(restored.mmap_capacity_bytes(), 0);
    tokio::time::timeout(Duration::from_secs(5), async {
        while restored.stats().mmap_bytes != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("periodic GC after restore");
    assert_eq!(restored.stats().entries, 0);
}

#[tokio::test]
async fn test_mmap_stats_count_sparse_files_and_reused_handles() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    assert_eq!(backend.stats().mmap_bytes, 0);
    backend
        .open_cache_only("empty", 0)
        .await
        .expect_err("zero size");
    assert_eq!(backend.stats().mmap_bytes, 0);

    let file = backend
        .open_cache_only("sparse", page_size + 1)
        .await
        .expect("open sparse");
    assert_eq!(backend.stats().mmap_bytes, 2 * page_size);
    assert_eq!(backend.stats().bytes_used, 0);
    let clone = backend.clone();
    let other_handle = clone
        .open_cache_only("sparse", page_size + 1)
        .await
        .expect("reopen");
    assert_eq!(clone.stats().mmap_bytes, 2 * page_size);
    drop(other_handle);
    drop(file);
    // Closing handles does not remove the entry or its mapping from the pool.
    assert_eq!(backend.stats().mmap_bytes, 2 * page_size);
    backend.evict_global().await.expect("remove idle mapping");
    assert_eq!(backend.stats().mmap_bytes, 0);
}

#[tokio::test]
async fn test_mmap_eviction_waits_for_last_bytes_clone() {
    use super::full_file_cache::cache_pool::CacheSlot;

    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("held-bytes", 4096)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0x5a; 4096])
        .await
        .expect("fill");
    let bytes = file.read_at(0, 4096).await.expect("read");
    let other_bytes = bytes.clone();
    let mapped = backend.stats().mmap_bytes;
    assert!(mapped >= 4096);
    drop(file);

    // Drive eviction on this single-thread runtime until it waits for the
    // read permit held by Bytes. No spawned task or timing-based sleep needed.
    let eviction = backend.evict_global();
    tokio::pin!(eviction);
    assert!(futures_util::poll!(eviction.as_mut()).is_pending());
    let cache_id = super::cache_key_digest("held-bytes");
    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Evicting(_)
    ));
    assert_eq!(backend.stats().mmap_bytes, mapped);
    assert_eq!(bytes.as_ref(), &[0x5a; 4096]);

    drop(bytes);
    assert!(futures_util::poll!(eviction.as_mut()).is_pending());
    assert_eq!(backend.stats().mmap_bytes, mapped);
    assert_eq!(other_bytes.as_ref(), &[0x5a; 4096]);

    drop(other_bytes);
    tokio::time::timeout(Duration::from_secs(5), eviction)
        .await
        .expect("eviction did not finish after releasing all Bytes")
        .expect("evict");
    let stats = backend.stats();
    assert_eq!(stats.entries, 0);
    assert_eq!(stats.bytes_used, 0);
    assert_eq!(stats.mmap_bytes, 0);
}

#[tokio::test]
async fn test_mmap_stats_do_not_decrease_when_only_blocks_are_evicted() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend.open_cache_only("punch", 4096).await.expect("open");
    file.refill_from_slice(0, &[0x5a; 4096])
        .await
        .expect("fill");
    let mapped = backend.stats().mmap_bytes;
    file.evict_all().await.expect("punch cached blocks");
    assert_eq!(backend.stats().bytes_used, 0);
    assert_eq!(backend.stats().mmap_bytes, mapped);
    drop(file);
    backend.evict_global().await.expect("remove mapping");
    assert_eq!(backend.stats().mmap_bytes, 0);
}

#[tokio::test]
async fn test_mmap_stats_restore_and_release_with_backend() {
    let tmp = tempdir().expect("create tempdir");
    let options = test_options(tmp.path());
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    let backend = FileCacheBackend::with_options(options.clone())
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("persist-mapping", page_size + 1)
        .await
        .expect("open");
    file.sync().await.expect("persist sparse entry");
    let total = backend.state.mmap_bytes.clone();
    drop(file);
    drop(backend);
    tokio::time::timeout(Duration::from_secs(5), async {
        while total.load(Ordering::Relaxed) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("release backend mappings");

    let restored = FileCacheBackend::with_options(options)
        .await
        .expect("restore");
    assert_eq!(restored.stats().entries, 1);
    assert_eq!(restored.stats().bytes_used, 0);
    assert_eq!(restored.stats().mmap_bytes, 2 * page_size);
    // Rename creates a replacement mapping and must retire the old charge.
    restored
        .rename_store_key("persist-mapping", "renamed-mapping")
        .await
        .expect("rename");
    assert_eq!(restored.stats().mmap_bytes, 2 * page_size);
    restored
        .evict_global()
        .await
        .expect("remove restored mapping");
    assert_eq!(restored.stats().mmap_bytes, 0);
}

#[tokio::test]
async fn test_runtime_capacity_is_shared_and_updates_pressure_and_stats() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.capacity_bytes = 64 * 1024;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let clone = backend.clone();
    let file = backend
        .open_cache_only("runtime-limit", 8192)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0x5a; 8192])
        .await
        .expect("fill");
    assert_eq!(backend.capacity_bytes(), 64 * 1024);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));

    clone.set_capacity_bytes(8192);
    assert_eq!(backend.capacity_bytes(), 8192);
    assert_eq!(backend.stat_path(None).expect("pool stat").total_size, 2);
    assert!(backend.state.is_full.load(Ordering::Relaxed));

    backend.set_capacity_bytes(64 * 1024);
    assert_eq!(clone.capacity_bytes(), 64 * 1024);
    assert_eq!(
        clone.stat_path(Some("/")).expect("pool stat").total_size,
        16
    );
    // A file's capacity is its logical size, independent of the pool limit.
    assert_eq!(
        clone
            .stat_path(Some("runtime-limit"))
            .expect("file stat")
            .total_size,
        2
    );
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_runtime_capacity_shrink_background_gc_preserves_open_entries() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let open = backend
        .open_cache_only("keep-open", 4096)
        .await
        .expect("open");
    open.refill_from_slice(0, &[0x5a; 4096])
        .await
        .expect("fill open");
    for key in ["idle-a", "idle-b"] {
        let idle = backend.open_cache_only(key, 4096).await.expect("open idle");
        idle.refill_from_slice(0, &[0x6b; 4096])
            .await
            .expect("fill idle");
    }
    assert_eq!(backend.stats().bytes_used, 3 * 4096);

    backend.set_capacity_bytes(8192);
    // No explicit eviction call: the existing periodic worker must see the update.
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.stats().bytes_used != 4096 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("periodic GC after shrinking capacity");
    assert!(backend.file_stats("idle-a").is_none());
    assert!(backend.file_stats("idle-b").is_none());
    assert_eq!(
        open.read_at(0, 4096).await.expect("read open").as_ref(),
        &[0x5a; 4096]
    );

    // Zero still cannot evict an open entry, even when all its bytes exceed the limit.
    backend.set_capacity_bytes(0);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().bytes_used, 4096);
    let open_entry = backend
        .get_cache_entry(&super::cache_key_digest("keep-open"))
        .expect("open entry");
    drop(open);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            drop(open_entry.refill_eviction_barrier.write().await);
            backend.eviction_inner().await;
            if backend.stats().bytes_used == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("keep-open should be reclaimed once its read permits are released");
}

#[tokio::test]
async fn test_runtime_capacity_growth_keeps_idle_cache_and_allows_refill() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    options.capacity_bytes = 8192;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let a = backend
        .open_cache_only("grow-a", 4096)
        .await
        .expect("open a");
    let b = backend
        .open_cache_only("grow-b", 4096)
        .await
        .expect("open b");
    a.refill_from_slice(0, &[1; 4096]).await.expect("fill a");
    b.refill_from_slice(0, &[2; 4096]).await.expect("fill b");
    assert!(backend.state.is_full.load(Ordering::Relaxed));

    backend.set_capacity_bytes(64 * 1024);
    drop(a);
    drop(b);
    backend.eviction_inner().await;
    assert_eq!(backend.stats().bytes_used, 8192);
    assert!(backend.file_stats("grow-a").is_some());
    assert!(backend.file_stats("grow-b").is_some());

    let c = backend
        .open_cache_only("grow-c", 4096)
        .await
        .expect("open c");
    c.refill_from_slice(0, &[3; 4096])
        .await
        .expect("fill beyond old capacity");
    assert_eq!(backend.stats().bytes_used, 3 * 4096);
}

#[tokio::test]
async fn test_runtime_capacity_zero_and_restore_affect_existing_file() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(MockSource::new(vec![0x5a; 3 * 4096], Duration::ZERO));
    let background_source: Arc<dyn VirtualFile> = source.clone();
    let file = backend
        .open_file("toggle-refill", source.clone())
        .await
        .expect("open");
    let _ = file.read_at(0, 4096).await.expect("warm block");
    assert_eq!(backend.stats().bytes_used, 4096);

    backend.set_capacity_bytes(0);
    let before_hit = source.read_calls();
    let _ = file
        .read_at(0, 4096)
        .await
        .expect("cached hit while disabled");
    assert_eq!(source.read_calls(), before_hit);
    let _ = file
        .read_at(4096, 4096)
        .await
        .expect("source read while disabled");
    assert_eq!(backend.stats().bytes_used, 4096);
    assert_eq!(file.query(4096, 4096).await.expect("uncached block"), 4096);
    let err = file
        .refill_from_slice(4096, &[0x5a; 4096])
        .await
        .expect_err("disabled writes");
    assert_eq!(err.downcast_ref::<Errno>(), Some(&Errno::ENOSPC));
    let err = file
        .background_refill_range(&background_source, 3 * 4096, 2, 1)
        .await
        .expect_err("disabled background fill");
    assert_eq!(err.downcast_ref::<Errno>(), Some(&Errno::ENOSPC));

    backend.set_capacity_bytes(64 * 1024);
    let mut buf = [0; 4096];
    assert_eq!(
        file.read_at_into(4096, &mut buf)
            .await
            .expect("refill after enabling"),
        4096
    );
    assert_eq!(buf, [0x5a; 4096]);
    file.background_refill_range(&background_source, 3 * 4096, 2, 1)
        .await
        .expect("background refill after enabling");
    assert_eq!(backend.stats().bytes_used, 3 * 4096);
    assert_eq!(file.query(4096, 2 * 4096).await.expect("cached blocks"), 0);
}

#[tokio::test]
async fn test_overlaybd_watermark_formula_alignment() {
    let tmp = tempdir().expect("create tempdir");
    let cap = 4 * GIB;
    let water_mark = FileCacheBackend::calc_water_mark(cap);
    assert_eq!(water_mark, cap * WATERMARK_RATIO / 100);

    let opt = FileCacheBackendOptions {
        cache_dir: tmp.path().join("formula"),
        capacity_bytes: cap,
        block_size: DEFAULT_BLOCK_SIZE,
        ..Default::default()
    };
    let backend = FileCacheBackend::with_options_and_trans_func(opt, None)
        .await
        .expect("backend");
    let expected_risk = cap
        .saturating_sub(EVICTION_MARK_BYTES)
        .max((water_mark + cap) / 2);
    assert_eq!(backend.risk_mark(), expected_risk);
}

#[tokio::test]
async fn test_full_file_cache_rejects_invalid_block_size() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4097;
    let err = FileCacheBackend::with_options(opt)
        .await
        .expect_err("unaligned block_size should fail");
    assert_err_contains(&err, "block_size must be");

    let mut opt = test_options(tmp.path());
    opt.block_size = 12 * 1024;
    let err = FileCacheBackend::with_options(opt)
        .await
        .expect_err("non-power-of-two block_size should fail");
    assert_err_contains(&err, "block_size must be");
}

#[tokio::test]
async fn test_capacity_zero_rejects_cache_write() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    opt.capacity_bytes = 0;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(8192, 1440);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("capacity-zero-write", src)
        .await
        .expect("open cached file");

    let err = file
        .write_at(0, &payload[..4096])
        .await
        .expect_err("cache write should fail");
    assert!(err_is_errno(&err, Errno::ENOSPC));
}

#[tokio::test]
async fn test_cached_fs_facade_open_access_rename_and_unlink() {
    let tmp = tempdir().expect("create tempdir");
    let src_root = tmp.path().join("src");
    tokio::fs::create_dir_all(src_root.join("dir"))
        .await
        .expect("create src dir");
    let src_path = src_root.join("dir").join("file");
    let payload = uniform_char_random_data(8192, 1224);
    write_local_file(&src_path, &payload)
        .await
        .expect("write source");

    let backend = FileCacheBackend::with_options(test_options(&tmp.path().join("cache")))
        .await
        .expect("backend");
    let source_fs = Arc::new(LocalFsSource::new(&src_root));
    let cached_fs = CachedFs::new(Some(source_fs.clone()), backend.clone());

    let cached = cached_fs.open("/dir/file", 0).await.expect("open cached");
    let got = cached.read_at(0, 4096).await.expect("cached read");
    assert_eq!(got.as_ref(), &payload[..4096]);
    assert!(backend.contains_src_name("/dir/file"));
    // Release the read permit held by the cached read result before the
    // entry is renamed and evicted below.
    drop(got);
    drop(cached);

    cached_fs
        .rename("/dir/file", "/dir/file_renamed")
        .await
        .expect("rename cache entry");
    assert!(!backend.contains_src_name("/dir/file"));
    assert!(backend.contains_src_name("/dir/file_renamed"));

    cached_fs.set_source(None);
    cached_fs
        .access("/dir/file_renamed", libc::F_OK)
        .await
        .expect("access renamed cache");
    let err = cached_fs
        .access("/dir/file", libc::F_OK)
        .await
        .expect_err("old cache key should be gone");
    assert_err_contains(&err, "cache entry not found");

    let cache_only = cached_fs
        .open("/dir/file_renamed", 0)
        .await
        .expect("open renamed cache-only");
    let got = cache_only
        .read_at(0, 4096)
        .await
        .expect("read renamed cache");
    assert_eq!(got.as_ref(), &payload[..4096]);
    // The read result holds a read permit on the entry's barrier; release it
    // before the entry is evicted below.
    drop(got);
    drop(cache_only);

    cached_fs
        .unlink("/dir/file_renamed")
        .await
        .expect("unlink cache-only key");
    let err = cached_fs
        .access("/dir/file_renamed", libc::F_OK)
        .await
        .expect_err("renamed key should be evicted");
    assert_err_contains(&err, "cache entry not found");
}

#[tokio::test]
async fn test_cached_fs_facade_open_is_lazy_like_cpp() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let payload = uniform_char_random_data(4096, 1441);
    let source_fs = Arc::new(CountingFsSource::new([(
        "/lazy/file".to_string(),
        payload.clone(),
    )]));
    let cached_fs = CachedFs::new(Some(source_fs.clone()), backend);

    let cached = cached_fs.open("/lazy/file", 0).await.expect("open cached");
    // With mmap-based cache, source.size() is queried at open time to
    // create the mmap region, so the lazy source is opened during open().
    assert_eq!(source_fs.open_calls(), 1);

    let got = cached
        .read_at(0, 4096)
        .await
        .expect("read source-backed miss");
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(source_fs.open_calls(), 1);

    drop(cached);
    source_fs.set_fail_open(true);

    let cached2 = cached_fs
        .open("/lazy/file", 0)
        .await
        .expect("reopen hot cache");
    // Re-open reuses existing cache entry, no new source open needed.
    assert_eq!(source_fs.open_calls(), 1);
    let got = cached2.read_at(0, 4096).await.expect("read hot cache");
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(source_fs.open_calls(), 1);
}

#[tokio::test]
async fn test_cached_fs_facade_unlink_prefers_source_fs_status() {
    let tmp = tempdir().expect("create tempdir");
    let src_root = tmp.path().join("src");
    tokio::fs::create_dir_all(&src_root)
        .await
        .expect("create src root");
    let src_path = src_root.join("unlink-me");
    let payload = uniform_char_random_data(4096, 1225);
    write_local_file(&src_path, &payload)
        .await
        .expect("write source");

    let backend = FileCacheBackend::with_options(test_options(&tmp.path().join("cache")))
        .await
        .expect("backend");
    let source_fs = Arc::new(LocalFsSource::new(&src_root));
    let cached_fs = CachedFs::new(Some(source_fs), backend.clone());

    let cached = cached_fs.open("/unlink-me", 0).await.expect("open cached");
    let _ = cached.read_at(0, 1024).await.expect("populate cache");
    assert!(backend.contains_src_name("/unlink-me"));
    drop(cached);

    cached_fs
        .unlink("/unlink-me")
        .await
        .expect("unlink through source fs");
    assert!(!src_path.exists());
    assert!(!backend.contains_src_name("/unlink-me"));

    let err = cached_fs
        .unlink("/unlink-me")
        .await
        .expect_err("unlink should return source fs status");
    assert_err_contains(&err, "No such file or directory");
}

#[tokio::test]
async fn test_cached_fs_facade_path_xattr_passthrough() {
    let tmp = tempdir().expect("create tempdir");
    let src_root = tmp.path().join("src");
    tokio::fs::create_dir_all(&src_root)
        .await
        .expect("create src root");
    let src_path = src_root.join("filexattr");
    write_local_file(&src_path, b"path-xattr")
        .await
        .expect("write source");

    let backend = FileCacheBackend::with_options(test_options(&tmp.path().join("cache")))
        .await
        .expect("backend");
    let source_fs = Arc::new(LocalFsSource::new(&src_root));
    let cached_fs = CachedFs::new(Some(source_fs), backend);

    let name = "user.cachedfsxattr";
    let value = b"cached-fs";
    if let Err(err) = cached_fs.setxattr("/filexattr", name, value, 0).await {
        let unsupported = err_is_errno(&err, Errno::ENOTSUP)
            || (libc::EOPNOTSUPP != libc::ENOTSUP && err_is_errno(&err, Errno::EOPNOTSUPP));
        if unsupported {
            return;
        }
        panic!("setxattr failed: {err}");
    }

    let names = cached_fs.listxattr("/filexattr").await.expect("listxattr");
    assert!(names.iter().any(|n| n == name));
    let got = cached_fs
        .getxattr("/filexattr", name)
        .await
        .expect("getxattr");
    assert_eq!(got.as_slice(), value);
    cached_fs
        .removexattr("/filexattr", name)
        .await
        .expect("removexattr");
}

#[tokio::test]
async fn test_cached_file_evict_does_not_forward_to_source() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let payload = uniform_char_random_data(8192, 1442);
    let source = Arc::new(EvictTrackingSource::new(payload.clone()));
    let file = backend
        .open_file("/evict/no-forward", source.clone())
        .await
        .expect("open cached file");

    let got = file.read_at(0, payload.len()).await.expect("fill cache");
    assert_eq!(got.as_ref(), payload.as_slice());
    // The read result holds a read permit on the entry's barrier; release it
    // before evicting below.
    drop(got);

    file.evict_range(0, 4096).await.expect("evict range");
    file.evict_all().await.expect("evict all");

    assert_eq!(source.evict_range_calls(), 0);
    assert_eq!(source.evict_all_calls(), 0);
}

#[tokio::test]
async fn test_cached_fs_facade_source_fs_passthrough_misc() {
    let tmp = tempdir().expect("create tempdir");
    let src_root = tmp.path().join("src");
    tokio::fs::create_dir_all(&src_root)
        .await
        .expect("create src root");

    let backend = FileCacheBackend::with_options(test_options(&tmp.path().join("cache")))
        .await
        .expect("backend");
    let source_fs = Arc::new(LocalFsSource::new(&src_root));
    let cached_fs = CachedFs::new(Some(source_fs), backend);

    cached_fs
        .mkdir("/dir", 0o755)
        .await
        .expect("mkdir through cached fs");
    assert!(src_root.join("dir").exists());

    let file_path = src_root.join("dir").join("file");
    write_local_file(&file_path, b"abc")
        .await
        .expect("write test file");
    let st = cached_fs.stat("/dir/file").await.expect("stat file");
    assert_eq!(st.len(), 3);

    let link_path = src_root.join("dir").join("link");
    std::os::unix::fs::symlink("file", &link_path).expect("create symlink");
    let target = cached_fs.readlink("/dir/link").await.expect("readlink");
    assert_eq!(target, PathBuf::from("file"));
    let lst = cached_fs.lstat("/dir/link").await.expect("lstat symlink");
    assert!(lst.file_type().is_symlink());

    let dirents = cached_fs.opendir("/dir").await.expect("opendir");
    assert!(dirents.iter().any(|s| s == "file"));
    assert!(dirents.iter().any(|s| s == "link"));

    let fs1 = cached_fs.statfs("/").await.expect("statfs");
    let fs2 = cached_fs.statvfs("/").await.expect("statvfs");
    assert!(fs1.f_bsize > 0);
    assert!(fs2.f_bsize > 0);

    cached_fs.mkdir("/empty", 0o755).await.expect("mkdir empty");
    cached_fs.rmdir("/empty").await.expect("rmdir empty");
    assert!(!src_root.join("empty").exists());
}

#[tokio::test]
async fn test_cached_fs_facade_misc_without_source_is_unsupported() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let cached_fs = CachedFs::new(None, backend);

    assert_eq!(
        cached_fs
            .mkdir("/d", 0o755)
            .await
            .expect_err("mkdir should fail")
            .to_string(),
        "mkdir is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .rmdir("/d")
            .await
            .expect_err("rmdir should fail")
            .to_string(),
        "rmdir is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .readlink("/l")
            .await
            .expect_err("readlink should fail")
            .to_string(),
        "readlink is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .stat("/x")
            .await
            .expect_err("stat should fail")
            .to_string(),
        "stat is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .lstat("/x")
            .await
            .expect_err("lstat should fail")
            .to_string(),
        "lstat is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .statfs("/")
            .await
            .expect_err("statfs should fail")
            .to_string(),
        "statfs is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .statvfs("/")
            .await
            .expect_err("statvfs should fail")
            .to_string(),
        "statvfs is not supported without source fs"
    );
    assert_eq!(
        cached_fs
            .opendir("/")
            .await
            .expect_err("opendir should fail")
            .to_string(),
        "opendir is not supported without source fs"
    );
}

#[tokio::test]
async fn test_sparse_file_evict_all_resets() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    opt.capacity_bytes = 1024 * 1024;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(8192, 9999);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("sparse-evict", src.clone())
        .await
        .expect("open cached file");

    // Fill block 0.
    let _ = file.read_at(0, 4096).await.expect("fill block 0");
    let stats_before = backend.stats();
    assert!(
        stats_before.bytes_used >= 4096,
        "bytes_used={}, expected >= 4096",
        stats_before.bytes_used
    );

    // Evict all blocks.
    file.evict_all().await.expect("evict all");
    let stats_after = backend.stats();
    assert!(stats_after.bytes_used < stats_before.bytes_used);

    // Re-read should go to source again.
    let got = file.read_at(0, 4096).await.expect("re-read after evict");
    assert_eq!(got.as_ref(), &payload[..4096]);
    assert!(src.read_calls() >= 2);
}

/// Helper: assert read_at and read_at_into return the same data on a VirtualFile.
async fn assert_read_at_into_matches(file: &dyn VirtualFile, offset: u64, len: usize) {
    let bytes_result = file.read_at(offset, len).await.expect("read_at failed");
    let mut into_buf = vec![0u8; len];
    let n = file
        .read_at_into(offset, &mut into_buf)
        .await
        .expect("read_at_into failed");
    assert_eq!(
        n,
        bytes_result.len(),
        "read_at_into length mismatch at offset={offset} len={len}"
    );
    assert_eq!(
        &into_buf[..n],
        &bytes_result[..],
        "read_at_into data mismatch at offset={offset} len={len}"
    );
}

#[tokio::test]
async fn test_cached_file_read_at_into_single_block() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(8192, 1234);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("read-into-single", src.clone())
        .await
        .expect("open cached file");

    // Single-block read
    assert_read_at_into_matches(file.as_ref(), 0, 4096).await;
    // Partial within a single block
    assert_read_at_into_matches(file.as_ref(), 100, 200).await;
}

#[tokio::test]
async fn test_cached_file_read_at_into_multi_block() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(16384, 5678);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("read-into-multi", src.clone())
        .await
        .expect("open cached file");

    // Multi-block read spanning 2 blocks
    assert_read_at_into_matches(file.as_ref(), 0, 8192).await;
    // Multi-block read spanning 3 blocks with partial first/last
    assert_read_at_into_matches(file.as_ref(), 1000, 10000).await;
}

#[tokio::test]
async fn test_cached_file_read_at_into_empty() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");

    let payload = vec![0x42; 4096];
    let src = Arc::new(MockSource::new(payload, Duration::ZERO));
    let file = backend
        .open_file("read-into-empty", src)
        .await
        .expect("open cached file");

    let mut buf = [];
    let n = file.read_at_into(0, &mut buf).await.expect("empty read");
    assert_eq!(n, 0);
}

/// Regression test for the eviction race condition:
/// concurrent readers + capacity pressure must never observe all-zero
/// (punched-hole) data from the mmap region.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "concurrency stress test; run manually with --ignored"]
async fn test_concurrent_read_during_capacity_eviction() {
    const NUM_KEYS: usize = 16;
    const BLOCK_SIZE: u64 = 4096;
    const DATA_SIZE: usize = BLOCK_SIZE as usize;
    const READER_ITERS: usize = 400;
    const NUM_READERS: usize = 32;

    let tmp = tempdir().expect("create tempdir");
    let opt = FileCacheBackendOptions {
        cache_dir: tmp.path().to_path_buf(),
        capacity_bytes: 4 * BLOCK_SIZE,
        block_size: BLOCK_SIZE,
        ..Default::default()
    };
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let mut expected: HashMap<String, Arc<Vec<u8>>> = HashMap::new();
    for i in 0..NUM_KEYS {
        let key = format!("/race/entry-{i}");
        let data = Arc::new(uniform_char_random_data(DATA_SIZE, 0xface + i as u64));
        assert!(data.iter().any(|&b| b != 0), "test data must be non-zero");
        expected.insert(key, data);
    }
    let expected = Arc::new(expected);

    let stop = Arc::new(AtomicBool::new(false));

    let mut handles = Vec::new();

    // Reader tasks: open, read, verify data for random keys.
    for reader_id in 0..NUM_READERS {
        let backend = backend.clone();
        let expected = expected.clone();
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(0xdead + reader_id as u64);
            let keys: Vec<String> = expected.keys().cloned().collect();
            for iter in 0..READER_ITERS {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let key = &keys[rng.random_range(0..keys.len())];
                let data = &expected[key];
                let src = Arc::new(MockSource::new(data.to_vec(), Duration::ZERO));
                let file = backend
                    .open_file(key.clone(), src)
                    .await
                    .expect("open cached file");
                let got = file
                    .read_at(0, DATA_SIZE)
                    .await
                    .expect("read cached block");
                assert_eq!(
                    got.as_ref(),
                    data.as_slice(),
                    "reader {reader_id} iter {iter} key {key}: data mismatch (possible eviction race)"
                );
            }
        }));
    }

    // Pressure task: keep filling cache to trigger eviction.
    {
        let backend = backend.clone();
        let expected = expected.clone();
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            let keys: Vec<String> = expected.keys().cloned().collect();
            let mut idx = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let key = &keys[idx % keys.len()];
                let data = &expected[key];
                let src = Arc::new(MockSource::new(data.to_vec(), Duration::ZERO));
                {
                    let file = backend
                        .open_file(key.clone(), src)
                        .await
                        .expect("open pressure file");
                    let _ = file.read_at(0, DATA_SIZE).await;
                }
                if idx.is_multiple_of(8) {
                    let _ = backend.evict_by_size(BLOCK_SIZE).await;
                }
                idx += 1;
                if idx > READER_ITERS * NUM_READERS {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    for h in &mut handles {
        if let Err(e) = h.await {
            stop.store(true, Ordering::Relaxed);
            panic!("task failed: {e}");
        }
    }
}

/// Regression for the 2026-08-11 cache-poison incident: eviction must clear
/// the in-memory bitmap before any destructive filesystem operation, so a
/// failed eviction can never leave a bitmap claiming blocks whose data is
/// already gone (which would serve zeroed bytes to every later read).
#[tokio::test]
async fn test_eviction_clears_bitmap_before_destroying_data() {
    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload = uniform_char_random_data(4096, 31);
    let source = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file_with_source_size("evict-order", source, payload.len() as u64)
        .await
        .expect("open cached file");
    assert_eq!(
        file.read_at(0, 4096).await.expect("warm read").as_ref(),
        payload.as_slice()
    );

    // Force eviction to fail at metadata removal: meta.bin is replaced by a
    // directory (fresh entries have no meta.bin until the first checkpoint).
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("evict-order"))
        .expect("entry");
    let meta_path = entry.paths.meta_path.clone();
    let _ = std::fs::remove_file(&meta_path);
    std::fs::create_dir(&meta_path).expect("replace meta.bin with a directory");
    entry
        .evict_all_blocks()
        .await
        .expect_err("eviction must fail when meta removal fails");

    assert!(
        entry.index.read().is_empty(),
        "a failed eviction must leave the in-memory bitmap cleared"
    );
    std::fs::remove_dir(&meta_path).expect("cleanup meta directory");
    assert_eq!(
        file.read_at(0, 4096)
            .await
            .expect("read after failed eviction")
            .as_ref(),
        payload.as_slice(),
        "reads after a failed eviction must fall back to the source"
    );
}

#[tokio::test]
async fn test_reserve_range_guard_punches_unless_committed() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let source = Arc::new(ControlledSource::new(vec![1u8; 8192], 4096));
    let _file = backend
        .open_file_with_source_size("reserve-guard", source, 8192)
        .await
        .expect("open cached file");
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("reserve-guard"))
        .expect("entry");
    let data_path = entry.paths.data_path.clone();
    let allocated_blocks = move || {
        std::fs::metadata(&data_path)
            .expect("stat cache data file")
            .blocks()
    };

    let baseline = allocated_blocks();
    let reservation = entry.reserve_range(0, 4096).expect("reserve");
    if allocated_blocks() == baseline {
        // Filesystem without fallocate support: reservation and punch are
        // no-ops and there is nothing further to verify.
        return;
    }

    drop(reservation);
    assert_eq!(
        allocated_blocks(),
        baseline,
        "dropping an uncommitted reservation must punch the range back"
    );

    entry.reserve_range(0, 4096).expect("reserve").commit();
    assert!(
        allocated_blocks() > baseline,
        "a committed reservation must keep the disk blocks"
    );
}

#[tokio::test]
async fn test_failed_foreground_refill_leaves_no_reserved_blocks() {
    use std::os::unix::fs::MetadataExt;

    let tmp = tempdir().expect("create tempdir");
    let mut options = test_options(tmp.path());
    options.block_size = 4096;
    let backend = FileCacheBackend::with_options(options)
        .await
        .expect("backend");
    let payload = uniform_char_random_data(8192, 42);
    let source = Arc::new(ControlledSource::new(payload.clone(), 4096));
    // Fail the refill's source read once; the foreground read then falls
    // back to a second, successful source read.
    source.fail_block(0, 1);
    let file = backend
        .open_file_with_source_size("refill-rollback", source.clone(), payload.len() as u64)
        .await
        .expect("open cached file");

    let bytes = file
        .read_at(0, 4096)
        .await
        .expect("read must fall back to the source after the failed refill");
    assert_eq!(bytes.as_ref(), &payload[..4096]);
    assert_eq!(source.calls(0), 2, "refill attempt plus fallback read");

    // The failed refill must neither publish the block nor account bytes...
    let stats = backend.file_stats("refill-rollback").expect("file stats");
    assert_eq!(stats.bytes_used, 0, "failed refill must not publish blocks");
    assert_eq!(
        backend.stats().bytes_used,
        0,
        "failed refill must not change capacity accounting"
    );

    // ...and must roll its reservation back: no allocated disk blocks may
    // remain in the sparse data file.
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("refill-rollback"))
        .expect("entry");
    assert_eq!(
        std::fs::metadata(&entry.paths.data_path)
            .expect("stat cache data file")
            .blocks(),
        0,
        "failed refill must leave the data file fully sparse"
    );
}

#[tokio::test]
async fn test_read_falls_back_to_source_while_eviction_holds_write_lock() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = uniform_char_random_data(4096, 0xdada);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("guarded", src.clone())
        .await
        .expect("open");
    let first = file.read_at(0, 4096).await.expect("fill");
    assert_eq!(first.as_ref(), payload.as_slice());
    assert_eq!(src.read_calls(), 1);
    // The cached read holds a read permit on the barrier for its whole
    // lifetime; release it before taking the write side below.
    drop(first);

    // 驱逐者持有写许可期间,读必须不阻塞并回源兜底(refill 与 read_block
    // 的 try_read 都失败,按 miss 处理)。
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("guarded"))
        .expect("entry");
    let _write = entry.refill_eviction_barrier.write().await;
    let served = tokio::time::timeout(Duration::from_secs(5), file.read_at(0, 4096))
        .await
        .expect("read must not block behind eviction")
        .expect("read under eviction");
    assert_eq!(served.as_ref(), payload.as_slice());
    assert_eq!(src.read_calls(), 2, "read must fall back to the source");
    drop(_write);
}

#[tokio::test]
async fn test_concurrent_reads_survive_open_entry_block_eviction() {
    const BLOCK: usize = 4096;
    const READERS: usize = 8;
    const ITERS: usize = 500;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 1024 * 1024;
    opt.block_size = BLOCK as u64;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload = Arc::new(uniform_char_random_data(BLOCK, 0xc0de));
    let src = Arc::new(MockSource::new(payload.to_vec(), Duration::ZERO));
    let file = backend.open_file("hot", src).await.expect("open");
    let _ = file.read_at(0, BLOCK).await.expect("fill");

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("hot"))
        .expect("entry");

    let stop = Arc::new(AtomicBool::new(false));
    let evictor = {
        let entry = entry.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let _ = entry.evict_all_blocks().await;
                tokio::task::yield_now().await;
            }
        })
    };

    let mut handles = Vec::new();
    for _ in 0..READERS {
        let file = file.clone();
        let payload = payload.clone();
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..ITERS {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let got = file.read_at(0, BLOCK).await.expect("read");
                assert_eq!(
                    got.as_ref(),
                    payload.as_slice(),
                    "reader observed corrupted data (eviction raced a zero-copy read)"
                );
            }
        }));
    }
    for handle in handles {
        handle.await.expect("reader panicked");
    }
    stop.store(true, Ordering::Relaxed);
    evictor.await.expect("evictor panicked");
}

#[tokio::test]
async fn test_idle_open_entries_are_block_evicted_under_pressure() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 6 * 1024;
    opt.block_size = 4096;
    opt.open_evict_idle = std::time::Duration::from_secs(60);
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let payload_a = uniform_char_random_data(4096, 0xaaa1);
    let payload_b = uniform_char_random_data(4096, 0xbbb2);
    let src_a = Arc::new(MockSource::new(payload_a.clone(), Duration::ZERO));
    let src_b = Arc::new(MockSource::new(payload_b.clone(), Duration::ZERO));

    // A、B 各钉住一个块并保持句柄打开(模拟长存活 sandbox)。
    let file_a = backend
        .open_file("open-a", src_a.clone())
        .await
        .expect("open a");
    let file_b = backend
        .open_file("open-b", src_b.clone())
        .await
        .expect("open b");
    let _ = file_a.read_at(0, 4096).await.expect("fill a");
    let _ = file_b.read_at(0, 4096).await.expect("fill b");
    assert_eq!(src_a.read_calls(), 1);
    assert_eq!(src_b.read_calls(), 1);

    // 把 A 的 last_access 老化到阈值之外;B 保持新鲜。
    let id_a = super::cache_key_digest("open-a");
    backend
        .get_cache_entry(&id_a)
        .expect("entry a")
        .last_access_nanos
        .store(0, Ordering::Relaxed);

    // 新模板 C:refill 触发压力驱逐,A 的 idle 块被回收,B(活跃)不受影响。
    let payload_c = uniform_char_random_data(4096, 0xccc3);
    let src_c = Arc::new(MockSource::new(payload_c.clone(), Duration::ZERO));
    let file_c = backend
        .open_file("open-c", src_c.clone())
        .await
        .expect("open c");
    let got_c = file_c.read_at(0, 4096).await.expect("fill c");
    assert_eq!(got_c.as_ref(), payload_c.as_slice());
    assert_eq!(src_c.read_calls(), 1);

    // 缓存满的情况下 C 仍然 populate 了自己的 entry。
    let c_stats = backend.file_stats("open-c").expect("stats for c");
    assert_eq!(c_stats.bytes_used, 4096);
    // B 的块保留;A 的块被回收但 entry 存活。
    let b_stats = backend.file_stats("open-b").expect("stats for b");
    assert_eq!(b_stats.bytes_used, 4096);
    let a_stats = backend.file_stats("open-a").expect("stats for a");
    assert_eq!(a_stats.bytes_used, 0);

    // A 再次读取时正常 refill,数据正确。
    let reread = file_a.read_at(0, 4096).await.expect("reread a");
    assert_eq!(reread.as_ref(), payload_a.as_slice());
    assert_eq!(src_a.read_calls(), 2);
}

#[tokio::test]
async fn test_concurrent_uncached_reads_fetch_source_once() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 4 * 4096;
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    // 用一个保持打开的 filler entry 把缓存池真正钉满(open 且 last_access
    // 新鲜,二层驱逐不会动它),使 is_full 在整个测试期间保持置位。
    let filler_payload = uniform_char_random_data(4 * 4096, 0x1eaf);
    let filler_src = Arc::new(MockSource::new(filler_payload, Duration::ZERO));
    let filler = backend
        .open_file("filler", filler_src)
        .await
        .expect("open filler");
    let _ = filler.read_at(0, 4 * 4096).await.expect("fill pool");

    let payload = uniform_char_random_data(4096, 0xfeed);
    // 50ms 源延迟保证 8 个读者的回源窗口重叠。
    let src = Arc::new(MockSource::new(payload.clone(), Duration::from_millis(50)));
    let file = backend.open_file("dedup", src.clone()).await.expect("open");

    let mut handles = Vec::new();
    for _ in 0..8 {
        let file = file.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            let got = file.read_at(0, 4096).await.expect("read");
            assert_eq!(got.as_ref(), payload.as_slice());
        }));
    }
    for handle in handles {
        handle.await.expect("reader task");
    }
    assert_eq!(
        src.read_calls(),
        1,
        "concurrent readers must share one source fetch"
    );
}

/// Fill a small cache backend with a pinned open entry so subsequent reads of
/// other files bypass cache admission and exercise `pread_from_source_dedup`.
async fn open_saturated_cache_backend(root: &Path) -> (FileCacheBackend, Arc<CachedFile>) {
    let mut opt = test_options(root);
    opt.capacity_bytes = 4 * 4096;
    opt.block_size = 4096;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");

    let filler_payload = uniform_char_random_data(4 * 4096, 0x1eaf);
    let filler_src = Arc::new(MockSource::new(filler_payload, Duration::ZERO));
    let filler = backend
        .open_file("filler", filler_src)
        .await
        .expect("open filler");
    let _ = filler.read_at(0, 4 * 4096).await.expect("fill pool");
    (backend, filler)
}

#[tokio::test(flavor = "current_thread")]
async fn test_uncached_read_dedup_recovers_after_creator_cancelled_on_transient_error() {
    let tmp = tempdir().expect("create tempdir");
    let (backend, _filler) = open_saturated_cache_backend(tmp.path()).await;

    let payload = uniform_char_random_data(4096, 0xca11);
    let src = Arc::new(ControlledSource::new(payload.clone(), 4096));
    src.gate_block(0);
    src.fail_block(0, 1);
    let file = backend
        .open_file("dedup-cancel-err", src.clone())
        .await
        .expect("open");

    let r1 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    src.wait_calls(0, 1).await;

    let r2 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    // Let r2 join the in-flight fanout created by r1.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(src.calls(0), 1, "r2 must join r1's in-flight source fetch");

    // Cancel the elected creator while the waiter is still awaiting the fetch.
    r1.abort();
    let _ = r1.await;

    // Complete the first attempt with a transient error; r2 drives it and fails.
    src.release_block(0);
    let err = r2
        .await
        .expect("r2 task")
        .expect_err("r2 must observe the transient error");
    assert_err_contains(&err, "forced source failure");

    // A subsequent read must start a fresh round instead of replaying the stale
    // error from a leaked miss_fanouts entry.
    src.release_block(0);
    let got = file
        .read_at(0, 4096)
        .await
        .expect("retry after cancelled creator must succeed");
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(src.calls(0), 2, "subsequent read must issue a fresh fetch");
}

#[tokio::test(flavor = "current_thread")]
async fn test_uncached_read_dedup_clears_entry_after_creator_cancelled_on_success() {
    let tmp = tempdir().expect("create tempdir");
    let (backend, _filler) = open_saturated_cache_backend(tmp.path()).await;

    let payload = uniform_char_random_data(4096, 0xca12);
    let src = Arc::new(ControlledSource::new(payload.clone(), 4096));
    src.gate_block(0);
    let file = backend
        .open_file("dedup-cancel-ok", src.clone())
        .await
        .expect("open");

    let r1 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    src.wait_calls(0, 1).await;

    let r2 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(src.calls(0), 1, "r2 must join r1's in-flight source fetch");

    // Cancel the creator; r2 still finishes the shared fetch cleanly, and a
    // third reader arriving while r2 is waiting still joins the in-flight round.
    r1.abort();
    let _ = r1.await;

    let r3 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        src.calls(0),
        1,
        "r3 must still share the in-flight fetch while r2 is waiting"
    );

    src.release_block(0);
    let got2 = r2
        .await
        .expect("r2 task")
        .expect("waiter must succeed after creator cancellation");
    let got3 = r3
        .await
        .expect("r3 task")
        .expect("late waiter must share the completed fetch");
    assert_eq!(got2.as_ref(), payload.as_slice());
    assert_eq!(got3.as_ref(), payload.as_slice());

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("dedup-cancel-ok"))
        .expect("cache entry");
    assert!(
        entry.miss_fanouts.lock().inflight.is_empty(),
        "completed fanout must be removed from miss_fanouts"
    );

    // The completed fanout entry must have been unregistered rather than
    // pinning the returned Bytes in miss_fanouts indefinitely.
    src.release_block(0);
    let got_again = file
        .read_at(0, 4096)
        .await
        .expect("subsequent uncached read");
    assert_eq!(got_again.as_ref(), payload.as_slice());
    assert_eq!(
        src.calls(0),
        2,
        "completed fanout must be unregistered so later reads start a fresh round"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_uncached_read_dedup_cancels_and_cleans_up_when_all_waiters_aborted() {
    let tmp = tempdir().expect("create tempdir");
    let (backend, _filler) = open_saturated_cache_backend(tmp.path()).await;

    let payload = uniform_char_random_data(4096, 0xca13);
    let src = Arc::new(ControlledSource::new(payload.clone(), 4096));
    src.gate_block(0);
    let file = backend
        .open_file("dedup-all-aborted", src.clone())
        .await
        .expect("open");

    let r1 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    src.wait_calls(0, 1).await;

    // Abort the sole reader before the source responds.
    r1.abort();
    let _ = r1.await;

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("dedup-all-aborted"))
        .expect("cache entry");
    assert!(
        entry.miss_fanouts.lock().inflight.is_empty(),
        "fanout must be removed as soon as its last waiter drops"
    );

    // With no remaining waiters, the in-flight fanout must be removed and
    // dropped so a later read starts a fresh round rather than reusing the
    // abandoned future.
    src.release_block(0);
    let got = file
        .read_at(0, 4096)
        .await
        .expect("read after sole reader abort must succeed");
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(
        src.calls(0),
        2,
        "abandoned fetch must be cancelled when the last waiter drops"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_uncached_read_dedup_recovers_after_source_panic() {
    let tmp = tempdir().expect("create tempdir");
    let (backend, _filler) = open_saturated_cache_backend(tmp.path()).await;

    let payload = uniform_char_random_data(4096, 0xca14);
    let src = Arc::new(ControlledSource::new(payload.clone(), 4096));
    src.panic_next_read();
    let file = backend
        .open_file("dedup-panic", src.clone())
        .await
        .expect("open");

    let r1 = {
        let file = file.clone();
        tokio::spawn(async move { file.read_at(0, 4096).await })
    };
    let join_err = r1.await.expect_err("first read must panic");
    assert!(join_err.is_panic());

    // A later read must start a fresh round instead of hitting the panicked
    // Shared future.
    let got = file
        .read_at(0, 4096)
        .await
        .expect("read after source panic must recover");
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(src.calls(0), 2);
}

#[tokio::test]
async fn test_checksum_disabled_creates_no_crc_and_preserves_legacy_behavior() {
    use std::os::unix::fs::FileExt;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 2 * 1024 * 1024;
    opt.block_size = 256 * 1024;
    assert!(!opt.checksum);

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let payload = uniform_char_random_data(256 * 1024, 0x1234);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("no-crc", src.clone())
        .await
        .expect("open");

    let got = file.read_at(0, 4096).await.expect("initial read");
    assert_eq!(got.as_ref(), &payload[..4096]);
    assert_eq!(src.read_calls(), 1);

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("no-crc"))
        .expect("entry");
    assert!(!entry.paths.crc_path.exists());

    // Zeroing 16 KiB in data is not verified when checksum=false.
    entry
        .data_file
        .write_all_at(&vec![0u8; 16 * 1024], 98_304)
        .expect("corrupt data");
    let after = file.read_at(98_304, 4096).await.expect("read");
    assert_eq!(after.as_ref(), &vec![0u8; 4096][..]);
    assert_eq!(src.read_calls(), 1);
}

#[tokio::test]
async fn test_checksum_enabled_detects_16k_zero_hole_and_self_heals_from_source() {
    use std::os::unix::fs::FileExt;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 2 * 1024 * 1024;
    opt.block_size = 256 * 1024;
    opt.checksum = true;

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let payload = uniform_char_random_data(256 * 1024, 0x5678);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("crc-heal", src.clone())
        .await
        .expect("open");

    let got = file.read_at(0, 4096).await.expect("initial read");
    assert_eq!(got.as_ref(), &payload[..4096]);
    assert_eq!(src.read_calls(), 1);

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("crc-heal"))
        .expect("entry");
    assert!(entry.paths.crc_path.exists());

    // Corrupt 16 KiB at offset 98_304 (same pattern as macOS mmap dirty-page loss).
    entry
        .data_file
        .write_all_at(&vec![0u8; 16 * 1024], 98_304)
        .expect("corrupt 16k hole");

    // Reading an untouched subblock still hits cache without refetching source.
    // Keep `got` alive across the first corrupted read to prove we never
    // self-deadlock when a caller still holds an earlier zero-copy Bytes.
    let healthy = file.read_at(0, 4096).await.expect("read healthy subblock");
    assert_eq!(healthy.as_ref(), &payload[..4096]);
    assert_eq!(src.read_calls(), 1);

    // While `got`/`healthy` hold read permits, reading the corrupted subblock
    // serves clean data directly from source without deadlocking.
    let fallback = file
        .read_at(98_304, 4096)
        .await
        .expect("read corrupted subblock while holding earlier slice");
    assert_eq!(fallback.as_ref(), &payload[98_304..102_400]);
    assert_eq!(src.read_calls(), 2);

    // Drop earlier zero-copy slices so repair can take try_write() and heal in-place.
    drop(got);
    drop(healthy);
    drop(fallback);

    let repaired = file
        .read_at(98_304, 4096)
        .await
        .expect("read corrupted subblock for in-place repair");
    assert_eq!(repaired.as_ref(), &payload[98_304..102_400]);
    assert_eq!(src.read_calls(), 3);
    drop(repaired);

    // Subsequent read hits the repaired cache without another source fetch.
    let cached_again = file
        .read_at(98_304, 4096)
        .await
        .expect("read repaired cache");
    assert_eq!(cached_again.as_ref(), &payload[98_304..102_400]);
    assert_eq!(src.read_calls(), 3);

    // Capacity accounting must not double-count the repaired block.
    assert_eq!(backend.stats().bytes_used, 256 * 1024);
}

#[tokio::test]
async fn test_checksum_enabled_cache_only_errors_on_corrupted_block() {
    use std::os::unix::fs::FileExt;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 2 * 1024 * 1024;
    opt.block_size = 256 * 1024;
    opt.checksum = true;

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let payload = uniform_char_random_data(256 * 1024, 0x9abc);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("crc-cache-only", src.clone())
        .await
        .expect("open");

    let _ = file.read_at(0, 4096).await.expect("fill");
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("crc-cache-only"))
        .expect("entry");
    entry
        .data_file
        .write_all_at(&vec![0u8; 16 * 1024], 98_304)
        .expect("corrupt");

    let err = file
        .read_at_with_flags(98_304, 4096, super::RW_V2_CACHE_ONLY)
        .await
        .expect_err("cache-only read must fail on checksum mismatch");
    assert!(
        err.to_string().contains("checksum mismatch"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn test_checksum_pwrite_partial_without_source_rejects_corrupted_block() {
    use std::os::unix::fs::FileExt;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 2 * 1024 * 1024;
    opt.block_size = 256 * 1024;
    opt.checksum = true;

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let payload = uniform_char_random_data(256 * 1024, 0xdef0);
    let src = Arc::new(MockSource::new(payload.clone(), Duration::ZERO));
    let file = backend
        .open_file("crc-pwrite-no-src", src)
        .await
        .expect("open");

    let _ = file.read_at(0, 4096).await.expect("fill block 0");
    file.set_source(None);

    let entry = backend
        .get_cache_entry(&super::cache_key_digest("crc-pwrite-no-src"))
        .expect("entry");
    entry
        .data_file
        .write_all_at(&vec![0u8; 16 * 1024], 98_304)
        .expect("corrupt 16k hole");

    // Partial write on a corrupted block without a source must fail instead of
    // silently zero-filling untouched bytes and recording fresh checksums.
    let err = file
        .write_at(0, &vec![0xaa; 4096])
        .await
        .expect_err("partial write on corrupted block without source must fail");
    assert_err_contains(
        &err,
        "cannot partially overwrite corrupted cached block 0 without source",
    );

    // Full-block overwrite replaces the entire valid range and succeeds.
    let replacement = uniform_char_random_data(256 * 1024, 0x1357);
    assert_eq!(
        file.write_at(0, &replacement)
            .await
            .expect("full-block overwrite should succeed"),
        replacement.len()
    );
    let got = file.read_at(0, replacement.len()).await.expect("read back");
    assert_eq!(got.as_ref(), replacement.as_slice());
}

#[tokio::test]
async fn test_cancelled_evict_global_restores_slot_and_wakes_open_waiter() {
    use super::full_file_cache::cache_pool::CacheSlot;

    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("cancel-evict-global", 4096)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0x5a; 4096])
        .await
        .expect("fill");
    let held_bytes = file.read_at(0, 4096).await.expect("read");
    drop(file);

    let cache_id = super::cache_key_digest("cancel-evict-global");

    // Start eviction and stop while it waits on the read permit held by `held_bytes`.
    let mut eviction = Box::pin(backend.evict_global());
    assert!(futures_util::poll!(eviction.as_mut()).is_pending());
    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Evicting(_)
    ));

    // A concurrent open parks on the `Evicting` notify.
    let reopen = backend.open_cache_only("cancel-evict-global", 4096);
    tokio::pin!(reopen);
    assert!(futures_util::poll!(reopen.as_mut()).is_pending());

    // Cancel the eviction future before the bitmap is cleared.
    drop(eviction);

    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Active(_)
    ));
    assert_eq!(backend.stats().bytes_used, 4096);

    // The parked open must wake promptly and still observe the cached data.
    let reopened = tokio::time::timeout(Duration::from_secs(5), reopen)
        .await
        .expect("open timed out after cancelled eviction")
        .expect("reopen");
    let data = reopened.read_at(0, 4096).await.expect("read reopened");
    assert_eq!(data.as_ref(), &[0x5a; 4096]);

    drop(data);
    drop(held_bytes);
    drop(reopened);

    // Subsequent eviction cleans up normally.
    backend.evict_global().await.expect("evict_global");
    assert_eq!(backend.stats().entries, 0);
    assert_eq!(backend.stats().bytes_used, 0);
}

#[tokio::test]
async fn test_cancelled_evict_store_key_restores_slot_and_wakes_open_waiter() {
    use super::full_file_cache::cache_pool::CacheSlot;

    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("cancel-evict-store-key", 4096)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0x3c; 4096])
        .await
        .expect("fill");
    let held_bytes = file.read_at(0, 4096).await.expect("read");
    drop(file);

    let cache_id = super::cache_key_digest("cancel-evict-store-key");

    let mut eviction = Box::pin(backend.evict_store_key("cancel-evict-store-key"));
    assert!(futures_util::poll!(eviction.as_mut()).is_pending());
    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Evicting(_)
    ));

    let reopen = backend.open_cache_only("cancel-evict-store-key", 4096);
    tokio::pin!(reopen);
    assert!(futures_util::poll!(reopen.as_mut()).is_pending());

    drop(eviction);

    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Active(_)
    ));
    let reopened = tokio::time::timeout(Duration::from_secs(5), reopen)
        .await
        .expect("open timed out after cancelled evict_store_key")
        .expect("reopen");
    let data = reopened.read_at(0, 4096).await.expect("read reopened");
    assert_eq!(data.as_ref(), &[0x3c; 4096]);
    drop((data, held_bytes, reopened));
}

#[tokio::test]
async fn test_cancelled_eviction_after_bitmap_clear_does_not_leak_slot_or_bytes() {
    use super::full_file_cache::cache_pool::CacheSlot;

    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("cancel-after-clear", 4096)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0x7e; 4096])
        .await
        .expect("fill");
    let held_bytes = file.read_at(0, 4096).await.expect("read");
    drop(file);
    assert_eq!(backend.stats().bytes_used, 4096);

    let cache_id = super::cache_key_digest("cancel-after-clear");
    let mut eviction = Box::pin(backend.evict_store_key("cancel-after-clear"));
    // Park on the refill/eviction barrier while `held_bytes` is alive.
    assert!(futures_util::poll!(eviction.as_mut()).is_pending());

    // Release the barrier and poll once so `evict_all_blocks_with` acquires the
    // write guard, clears the bitmap, updates byte accounting, and yields on
    // `spawn_blocking`.
    drop(held_bytes);
    let _ = futures_util::poll!(eviction.as_mut());
    // Drop regardless of whether `spawn_blocking` finished synchronously or is
    // still pending; neither path may strand `CacheSlot::Evicting` or leak bytes.
    drop(eviction);

    assert_eq!(backend.stats().bytes_used, 0);
    let reopened = tokio::time::timeout(
        Duration::from_secs(5),
        backend.open_cache_only("cancel-after-clear", 4096),
    )
    .await
    .expect("open timed out after mid-eviction cancellation")
    .expect("reopen");
    reopened
        .refill_from_slice(0, &[0x99; 4096])
        .await
        .expect("refill after cancelled eviction");
    let got = reopened
        .read_at(0, 4096)
        .await
        .expect("read refilled data after cancelled eviction");
    assert_eq!(got.as_ref(), &[0x99; 4096]);
    assert_eq!(backend.stats().bytes_used, 4096);
    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Active(_)
    ));
}

#[tokio::test]
async fn test_failed_evict_entry_releases_current_bytes_and_clears_pressure() {
    use super::full_file_cache::cache_pool::CacheSlot;

    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 16 * 1024;
    opt.block_size = 4096;

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let file = backend
        .open_cache_only("fail-evict-entry", 16 * 1024)
        .await
        .expect("open");
    file.refill_from_slice(0, &vec![0xaa; 16 * 1024])
        .await
        .expect("fill");
    let cache_id = super::cache_key_digest("fail-evict-entry");
    let entry_dir = backend
        .get_cache_entry(&cache_id)
        .expect("entry")
        .paths
        .dir
        .clone();
    drop(file);

    assert_eq!(backend.stats().bytes_used, 16 * 1024);
    assert!(backend.state.is_full.load(Ordering::Relaxed));

    // Remove the entry directory so `evict_all_blocks_with` clears the in-memory
    // bitmap and then fails when opening the directory for sync.
    std::fs::remove_dir_all(&entry_dir).expect("remove entry dir");

    backend.evict_global().await.expect("evict_global");

    // Failed physical eviction restores the entry as Active, but its cleared
    // bitmap bytes must not stay leaked in `current_bytes` or pin `is_full`.
    assert!(matches!(
        backend.state.cache_entries.get(&cache_id).unwrap().value(),
        CacheSlot::Active(_)
    ));
    assert_eq!(
        backend
            .get_cache_entry(&cache_id)
            .expect("restored entry")
            .total_cached_bytes(),
        0
    );
    assert_eq!(backend.stats().bytes_used, 0);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
    assert_eq!(backend.state.evict_global.load(Ordering::Relaxed), 0);

    // Another file can now refill under the same capacity limit.
    let other = backend
        .open_cache_only("other-after-failed-evict", 4096)
        .await
        .expect("open other");
    other
        .refill_from_slice(0, &[0xbb; 4096])
        .await
        .expect("refill other");
    assert_eq!(backend.stats().bytes_used, 4096);
}

#[tokio::test]
async fn test_failed_open_entry_eviction_releases_current_bytes_and_clears_pressure() {
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.capacity_bytes = 16 * 1024;
    opt.block_size = 4096;
    opt.open_evict_idle = Duration::from_secs(60);

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let file = backend
        .open_cache_only("fail-open-evict", 16 * 1024)
        .await
        .expect("open");
    file.refill_from_slice(0, &vec![0xcc; 16 * 1024])
        .await
        .expect("fill");

    let cache_id = super::cache_key_digest("fail-open-evict");
    let entry = backend.get_cache_entry(&cache_id).expect("entry");
    // Mark the open entry as idle so Tier-2 eviction targets its blocks.
    entry.last_access_nanos.store(1, Ordering::Relaxed);
    std::fs::remove_dir_all(&entry.paths.dir).expect("remove entry dir");

    assert_eq!(backend.stats().bytes_used, 16 * 1024);
    assert!(backend.state.is_full.load(Ordering::Relaxed));

    backend.eviction_inner().await;

    assert_eq!(entry.total_cached_bytes(), 0);
    assert_eq!(backend.stats().bytes_used, 0);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
    drop(file);
}

#[tokio::test]
async fn test_failed_file_evict_all_releases_current_bytes() {
    let tmp = tempdir().expect("create tempdir");
    let backend = FileCacheBackend::with_options(test_options(tmp.path()))
        .await
        .expect("backend");
    let file = backend
        .open_cache_only("fail-file-evict-all", 8192)
        .await
        .expect("open");
    file.refill_from_slice(0, &[0xdd; 8192])
        .await
        .expect("fill");
    assert_eq!(backend.stats().bytes_used, 8192);

    let cache_id = super::cache_key_digest("fail-file-evict-all");
    let entry = backend.get_cache_entry(&cache_id).expect("entry");
    std::fs::remove_dir_all(&entry.paths.dir).expect("remove entry dir");

    assert!(file.evict_all().await.is_err());
    assert_eq!(entry.total_cached_bytes(), 0);
    assert_eq!(backend.stats().bytes_used, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_eviction_passes_reclaim_only_excess() {
    const PAGE: u64 = 4096;
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = PAGE;
    opt.capacity_bytes = 150 * PAGE;
    let backend = FileCacheBackend::with_options(opt.clone())
        .await
        .expect("backend");
    for i in 0..120 {
        let key = format!("warm-{i}");
        let file = backend
            .open_cache_only(&key, PAGE)
            .await
            .expect("open warm entry");
        file.refill_from_slice(0, &[1; PAGE as usize])
            .await
            .expect("fill warm entry");
        backend
            .get_cache_entry(&super::cache_key_digest(&key))
            .expect("warm cache entry")
            .checkpoint()
            .await
            .expect("checkpoint warm entry");
    }
    assert_eq!(backend.stats().bytes_used, 120 * PAGE);
    drop(backend);

    // Reopen at 100 blocks (90-block watermark), leaving 30 blocks over target.
    opt.capacity_bytes = 100 * PAGE;
    let backend = FileCacheBackend::with_options(opt)
        .await
        .expect("reopen backend");
    let start = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let b = backend.clone();
        let barrier = start.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            b.eviction_inner().await;
        }));
    }
    for task in tasks {
        task.await.expect("eviction task");
    }

    let stat = backend.stat_path(None).expect("stat_path");
    assert_eq!(stat.evict_global, 30 * PAGE);
    assert_eq!(backend.stats().bytes_used, 90 * PAGE);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_foreground_enospc_retry_waits_for_active_eviction_and_caches() {
    const PAGE: u64 = 4096;
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = PAGE;
    opt.capacity_bytes = 20 * PAGE;
    let backend = FileCacheBackend::with_options(opt.clone())
        .await
        .expect("backend");
    for i in 0..15 {
        let key = format!("old-{i}");
        let file = backend
            .open_cache_only(&key, PAGE)
            .await
            .expect("open old entry");
        file.refill_from_slice(0, &[1; PAGE as usize])
            .await
            .expect("fill old entry");
        backend
            .get_cache_entry(&super::cache_key_digest(&key))
            .expect("old cache entry")
            .checkpoint()
            .await
            .expect("checkpoint old entry");
    }
    drop(backend);

    // Reopen at 10 blocks (9-block watermark, 6-block excess, is_full=true).
    opt.capacity_bytes = 10 * PAGE;
    let backend = FileCacheBackend::with_options(opt)
        .await
        .expect("reopen backend");
    assert!(backend.state.is_full.load(Ordering::Relaxed));

    let guard = backend.state.eviction_lock.lock().await;
    let b = backend.clone();
    let mut reader = tokio::spawn(async move {
        let source = Arc::new(MockSource::new(vec![0x55; PAGE as usize], Duration::ZERO));
        let file = b
            .open_file("incoming", source)
            .await
            .expect("open incoming");
        let data = file.read_at(0, PAGE as usize).await.expect("read incoming");
        assert_eq!(data[0], 0x55);
        // Keep the open handle alive until post-read assertions check the entry.
        file
    });

    // While another eviction pass holds eviction_lock, the ENOSPC retry must
    // wait instead of returning early while the cache is still full.
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut reader)
        .await
        .is_err());

    drop(guard);
    let file = reader.await.expect("reader task");
    let incoming = backend
        .get_cache_entry(&super::cache_key_digest("incoming"))
        .expect("incoming entry cached");
    assert_eq!(incoming.total_cached_bytes(), PAGE);
    let stat = backend.stat_path(None).expect("stat_path");
    assert_eq!(stat.evict_global, 7 * PAGE);
    assert_eq!(backend.stats().bytes_used, 9 * PAGE);
    assert!(!backend.state.is_full.load(Ordering::Relaxed));
    drop(file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_refill_from_slice_releases_barrier_before_eviction() {
    const PAGE: u64 = 4096;
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = PAGE;
    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let file = backend
        .open_cache_only("write-key", PAGE)
        .await
        .expect("open write-key");
    let entry = backend
        .get_cache_entry(&super::cache_key_digest("write-key"))
        .expect("write-key entry");

    let guard = backend.state.eviction_lock.lock().await;
    let refill = tokio::spawn(async move {
        let written = file
            .refill_from_slice(0, &[0x33; PAGE as usize])
            .await
            .expect("refill_from_slice");
        assert_eq!(written, PAGE as usize);
    });

    for _ in 0..200 {
        if entry.total_cached_bytes() == PAGE {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(entry.total_cached_bytes(), PAGE);

    // Must acquire the write barrier while eviction_lock is still held.
    let write_barrier = tokio::time::timeout(
        Duration::from_secs(2),
        entry.refill_eviction_barrier.write(),
    )
    .await
    .expect("refill_from_slice held barrier while awaiting eviction_lock");
    drop(write_barrier);
    drop(guard);
    refill.await.expect("refill task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_auto_eviction_skips_open_entry_holding_bytes_without_deadlock() {
    const PAGE: u64 = 4096;
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = PAGE;
    opt.capacity_bytes = PAGE;
    opt.open_evict_idle = Duration::from_secs(60);

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let source_a = Arc::new(MockSource::new(vec![0x11; PAGE as usize], Duration::ZERO));
    let file_a = backend
        .open_file("file-a", source_a)
        .await
        .expect("open file-a");
    file_a
        .refill_from_slice(0, &[0x11; PAGE as usize])
        .await
        .expect("fill file-a");
    let entry_a = backend
        .get_cache_entry(&super::cache_key_digest("file-a"))
        .expect("entry-a");
    let bytes_a = file_a.read_at(0, PAGE as usize).await.expect("read file-a");
    assert_eq!(bytes_a[0], 0x11);
    assert!(
        entry_a.refill_eviction_barrier.try_write().is_err(),
        "expected held Bytes from file-a to retain the read permit"
    );
    // Age open entry A past open_evict_idle so Tier-2 eviction targets it.
    entry_a.last_access_nanos.store(1, Ordering::Relaxed);

    // Reading file B triggers eviction_inner() while bytes_a holds A's read permit.
    let source_b = Arc::new(MockSource::new(vec![0x22; PAGE as usize], Duration::ZERO));
    let file_b = backend
        .open_file("file-b", source_b)
        .await
        .expect("open file-b");
    let bytes_b = tokio::time::timeout(Duration::from_secs(2), file_b.read_at(0, PAGE as usize))
        .await
        .expect("auto eviction deadlocked on busy open entry A")
        .expect("read file-b");
    assert_eq!(bytes_b[0], 0x22);
    assert_eq!(entry_a.total_cached_bytes(), PAGE);
    assert_eq!(bytes_a[0], 0x11);

    // Once bytes_a is dropped (and any in-flight checkpoint worker releases its
    // read permit), Tier-2 eviction reclaims A normally.
    drop(bytes_a);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            drop(entry_a.refill_eviction_barrier.write().await);
            backend.eviction_inner().await;
            if entry_a.total_cached_bytes() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("open entry-a should be reclaimed once its read permits are released");
    drop(file_b);
    drop(file_a);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_auto_eviction_skips_closed_entry_holding_bytes_without_deadlock() {
    const PAGE: u64 = 4096;
    let tmp = tempdir().expect("create tempdir");
    let mut opt = test_options(tmp.path());
    opt.block_size = PAGE;
    opt.capacity_bytes = PAGE;
    opt.open_evict_idle = Duration::ZERO;

    let backend = FileCacheBackend::with_options(opt).await.expect("backend");
    let source_a = Arc::new(MockSource::new(vec![0x33; PAGE as usize], Duration::ZERO));
    let file_a = backend
        .open_file("closed-a", source_a)
        .await
        .expect("open closed-a");
    file_a
        .refill_from_slice(0, &[0x33; PAGE as usize])
        .await
        .expect("fill closed-a");
    let entry_a = backend
        .get_cache_entry(&super::cache_key_digest("closed-a"))
        .expect("entry-a");
    let bytes_a = file_a
        .read_at(0, PAGE as usize)
        .await
        .expect("read closed-a");
    assert_eq!(bytes_a[0], 0x33);
    assert!(
        entry_a.refill_eviction_barrier.try_write().is_err(),
        "expected held Bytes from closed-a to retain the read permit"
    );
    // Close file A while still holding its zero-copy Bytes so Tier-1 targets it.
    drop(file_a);
    entry_a.last_access_nanos.store(1, Ordering::Relaxed);

    let source_b = Arc::new(MockSource::new(vec![0x44; PAGE as usize], Duration::ZERO));
    let file_b = backend
        .open_file("file-b", source_b)
        .await
        .expect("open file-b");
    let bytes_b = tokio::time::timeout(Duration::from_secs(2), file_b.read_at(0, PAGE as usize))
        .await
        .expect("auto eviction deadlocked on busy closed entry A")
        .expect("read file-b");
    assert_eq!(bytes_b[0], 0x44);
    assert!(backend
        .get_cache_entry(&super::cache_key_digest("closed-a"))
        .is_some());
    assert_eq!(entry_a.total_cached_bytes(), PAGE);
    assert_eq!(bytes_a[0], 0x33);

    // Once bytes_a is dropped (and any in-flight checkpoint worker releases its
    // read permit), Tier-1 eviction reclaims closed-a normally.
    drop(bytes_a);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            drop(entry_a.refill_eviction_barrier.write().await);
            backend.eviction_inner().await;
            if backend
                .get_cache_entry(&super::cache_key_digest("closed-a"))
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("closed-a should be reclaimed once its read permits are released");
    drop(file_b);
}
