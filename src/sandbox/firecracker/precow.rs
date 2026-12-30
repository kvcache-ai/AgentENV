//! Startup hot-write-page learning and pre-COW range cache for snapshot resume.
//!
//! Bounded inline sampling runs once per resumed VM instance after readiness (from
//! `wait_for_ready`, covering both `start()` and the server's `start_nowait()` +
//! `wait_for_ready()` path). Sampling is bounded per snapshot by `profile_windows`
//! valid windows, `max_attempts` total attempts, `max_window_pages` per window and
//! `learn_timeout_ms` per sample. Published ranges are cached in process memory by
//! canonical artifact paths plus file size/mtime fingerprints and are applied via
//! `PUT /vm/pre-fault-memory` before `resume_vm` under an apply timeout and a
//! node-wide concurrency cap.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, UNIX_EPOCH};

use anyhow::{Context, Result};
use dashmap::DashMap;
use firecracker_client::models::{
    DirtyMemoryRanges, GuestRegionUffdMapping, PreFaultMemoryRange, PreFaultMemoryRequest,
};
use hyper::Method;
use tracing::{debug, trace, warn};

use crate::cfg::{ConfigManager, MemoryStartupPrecowConfig};

use super::socket::UnixSocketClient;

const PAGE_SIZE: u64 = 4096;
const MAX_CACHED_SNAPSHOTS: usize = 256;
const MAX_PRE_FAULT_FAILURES: u32 = 3;

static PRECOW_UNSUPPORTED: AtomicBool = AtomicBool::new(false);
static PRECOW_IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

struct CacheEntry {
    windows: VecDeque<BTreeSet<u64>>,
    pending: usize,
    attempts: usize,
    ranges: Option<Vec<(u64, u64)>>,
    publishing: bool,
    learn_disabled: bool,
    precow_failures: u32,
    precow_disabled: bool,
    last_used: Instant,
}

impl Default for CacheEntry {
    fn default() -> Self {
        Self {
            windows: VecDeque::new(),
            pending: 0,
            attempts: 0,
            ranges: None,
            publishing: false,
            learn_disabled: false,
            precow_failures: 0,
            precow_disabled: false,
            last_used: Instant::now(),
        }
    }
}

impl CacheEntry {
    fn begin_attempt(&mut self, cfg: &MemoryStartupPrecowConfig) -> bool {
        self.last_used = Instant::now();
        if self.publishing || self.ranges.is_some() || self.learn_disabled {
            return false;
        }
        if self.attempts >= cfg.max_attempts {
            if self.pending != 0 {
                return false;
            }
            self.windows.clear();
            self.learn_disabled = true;
            debug!(
                attempts = self.attempts,
                "startup pre-COW learning budget exhausted; disabling learning for snapshot"
            );
            return false;
        }
        if self.windows.len() + self.pending >= cfg.profile_windows {
            return false;
        }
        self.attempts += 1;
        self.pending += 1;
        true
    }

    fn finish_attempt(
        &mut self,
        sample: Option<BTreeSet<u64>>,
        cfg: &MemoryStartupPrecowConfig,
    ) -> Option<VecDeque<BTreeSet<u64>>> {
        self.pending = self.pending.saturating_sub(1);
        self.last_used = Instant::now();
        if self.learn_disabled || self.ranges.is_some() || self.publishing {
            return None;
        }
        if let Some(pages) = sample {
            self.windows.push_back(pages);
            if self.windows.len() >= cfg.profile_windows {
                self.publishing = true;
                return Some(std::mem::take(&mut self.windows));
            }
        }
        if self.attempts >= cfg.max_attempts && self.pending == 0 {
            self.windows.clear();
            self.learn_disabled = true;
            debug!(
                attempts = self.attempts,
                "startup pre-COW learning attempts exhausted; disabling learning for snapshot"
            );
        }
        None
    }

    fn complete_publish(&mut self, ranges: Vec<(u64, u64)>) {
        self.publishing = false;
        self.windows.clear();
        self.ranges = Some(ranges);
    }

    fn abort_publish(&mut self) {
        self.publishing = false;
    }
}

struct PendingGuard {
    entry: Arc<Mutex<CacheEntry>>,
    armed: bool,
}

impl PendingGuard {
    fn finish(
        mut self,
        sample: Option<BTreeSet<u64>>,
        cfg: &MemoryStartupPrecowConfig,
    ) -> Option<VecDeque<BTreeSet<u64>>> {
        let mut state = lock_entry(&self.entry);
        self.armed = false;
        state.finish_attempt(sample, cfg)
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut state = lock_entry(&self.entry);
            state.pending = state.pending.saturating_sub(1);
        }
    }
}

struct PublishGuard {
    entry: Arc<Mutex<CacheEntry>>,
    completed: bool,
}

impl PublishGuard {
    fn complete(mut self, ranges: Vec<(u64, u64)>) {
        lock_entry(&self.entry).complete_publish(ranges);
        self.completed = true;
    }
}

impl Drop for PublishGuard {
    fn drop(&mut self) {
        if !self.completed {
            lock_entry(&self.entry).abort_publish();
        }
    }
}

pub(super) struct PrecowSlotGuard {
    counter: &'static AtomicUsize,
}

impl Drop for PrecowSlotGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

fn cache() -> &'static DashMap<String, Arc<Mutex<CacheEntry>>> {
    static CACHE: OnceLock<DashMap<String, Arc<Mutex<CacheEntry>>>> = OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

fn lock_entry<'a>(entry: &'a Mutex<CacheEntry>) -> std::sync::MutexGuard<'a, CacheEntry> {
    entry.lock().unwrap_or_else(|poison| poison.into_inner())
}

pub(super) fn enabled() -> bool {
    let memory = &ConfigManager::global_config().memory_snapshot;
    // KVM dirty-log learning requires KVM dirty-page tracking; with track_dirty_pages=false
    // Firecracker falls back to mincore (resident pages, not guest-written pages).
    memory.startup_precow.enabled && memory.track_dirty_pages
}

fn file_fingerprint(path: &Path) -> String {
    match std::fs::metadata(path) {
        Ok(meta) => {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            format!("{}:{mtime}", meta.len())
        }
        Err(_) => "missing".to_string(),
    }
}

pub(super) fn cache_key(vm_state_path: &Path, mem_image_config_path: &Path) -> String {
    let vm_path: PathBuf =
        std::fs::canonicalize(vm_state_path).unwrap_or_else(|_| vm_state_path.to_path_buf());
    let mem_path: PathBuf = std::fs::canonicalize(mem_image_config_path)
        .unwrap_or_else(|_| mem_image_config_path.to_path_buf());
    let vm_fp = file_fingerprint(vm_state_path);
    let mem_fp = file_fingerprint(mem_image_config_path);
    format!(
        "{}|{vm_fp}|{}|{mem_fp}",
        vm_path.display(),
        mem_path.display()
    )
}

fn get_or_insert_entry_in(
    map: &DashMap<String, Arc<Mutex<CacheEntry>>>,
    key: &str,
    cap: usize,
) -> Arc<Mutex<CacheEntry>> {
    if let Some(existing) = map.get(key) {
        let entry = Arc::clone(existing.value());
        drop(existing);
        lock_entry(&entry).last_used = Instant::now();
        return entry;
    }
    static INSERT_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let insert_lock = INSERT_LOCK.get_or_init(|| Mutex::new(()));
    let _guard = insert_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if let Some(existing) = map.get(key) {
        let entry = Arc::clone(existing.value());
        drop(existing);
        lock_entry(&entry).last_used = Instant::now();
        return entry;
    }
    evict_if_full(map, cap);
    map.entry(key.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(CacheEntry::default())))
        .value()
        .clone()
}

fn evict_if_full(map: &DashMap<String, Arc<Mutex<CacheEntry>>>, cap: usize) {
    if map.len() < cap {
        return;
    }
    let mut candidates: Vec<(Instant, String)> = map
        .iter()
        .map(|item| {
            let last_used = lock_entry(item.value()).last_used;
            (last_used, item.key().clone())
        })
        .collect();
    candidates.sort_unstable();
    let removals = map.len().saturating_sub(cap.saturating_sub(1)).max(1);
    for (_, victim_key) in candidates.into_iter().take(removals) {
        map.remove(&victim_key);
    }
}

fn get_or_create_entry(key: &str) -> Arc<Mutex<CacheEntry>> {
    get_or_insert_entry_in(cache(), key, MAX_CACHED_SNAPSHOTS)
}

pub(super) fn ranges_for_resume(key: &str) -> Option<Vec<(u64, u64)>> {
    if !enabled() || PRECOW_UNSUPPORTED.load(Ordering::Acquire) {
        return None;
    }
    let entry = cache().get(key).map(|r| Arc::clone(r.value()))?;
    let mut state = lock_entry(&entry);
    state.last_used = Instant::now();
    if state.precow_disabled {
        return None;
    }
    let ranges = state.ranges.clone()?;
    if ranges.is_empty() {
        return None;
    }
    trace!(
        ranges = ranges.len(),
        "startup pre-COW ranges selected for resume"
    );
    Some(ranges)
}

pub(super) fn try_acquire_precow_slot(max_concurrent: usize) -> Option<PrecowSlotGuard> {
    try_acquire_slot(&PRECOW_IN_FLIGHT, max_concurrent)
}

fn try_acquire_slot(counter: &'static AtomicUsize, max: usize) -> Option<PrecowSlotGuard> {
    let max = max.max(1);
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        if cur >= max {
            return None;
        }
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return Some(PrecowSlotGuard { counter }),
            Err(actual) => cur = actual,
        }
    }
}

pub(super) fn note_pre_fault_success(key: &str) {
    if let Some(entry) = cache().get(key).map(|r| Arc::clone(r.value())) {
        lock_entry(&entry).precow_failures = 0;
    }
}

pub(super) fn note_pre_fault_error(key: &str, error: &anyhow::Error) {
    let detail = format!("{error:#}");
    if detail.contains("KVM_CAP_PRE_FAULT_MEMORY") || detail.contains("PUT /vm/pre-fault-memory") {
        PRECOW_UNSUPPORTED.store(true, Ordering::Release);
    }
    if let Some(entry) = cache().get(key).map(|r| Arc::clone(r.value())) {
        let mut state = lock_entry(&entry);
        state.precow_failures = state.precow_failures.saturating_add(1);
        if state.precow_failures >= MAX_PRE_FAULT_FAILURES && !state.precow_disabled {
            state.precow_disabled = true;
            warn!(
                failures = state.precow_failures,
                "startup pre-COW failed repeatedly; disabling pre-COW for snapshot"
            );
        }
    }
}

pub(super) async fn learn_sample_now(client: UnixSocketClient, key: String) {
    if !enabled() || PRECOW_UNSUPPORTED.load(Ordering::Acquire) {
        return;
    }
    let cfg = ConfigManager::global_config()
        .memory_snapshot
        .startup_precow
        .clone();
    let entry = get_or_create_entry(&key);

    let pending = {
        let mut state = lock_entry(&entry);
        if !state.begin_attempt(&cfg) {
            return;
        }
        PendingGuard {
            entry: Arc::clone(&entry),
            armed: true,
        }
    };

    let sampled = tokio::time::timeout(
        Duration::from_millis(cfg.learn_timeout_ms),
        sample_dirty_pages(&client, cfg.max_window_pages),
    )
    .await
    .ok()
    .flatten();

    let windows = pending.finish(sampled, &cfg);
    if let Some(windows) = windows {
        let pub_guard = PublishGuard {
            entry: Arc::clone(&entry),
            completed: false,
        };
        let (min_hits, max_pages, max_ranges) =
            (cfg.min_window_hits, cfg.max_pages, cfg.max_ranges);
        let timeout = Duration::from_millis(cfg.learn_timeout_ms);
        let computed = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || {
                compute_precow_ranges(&windows, min_hits, max_pages, max_ranges)
            }),
        )
        .await;
        if let Ok(Ok(ranges)) = computed {
            let count = ranges.len();
            let total_bytes: u64 = ranges.iter().map(|(_, len)| *len).sum();
            pub_guard.complete(ranges);
            debug!(
                ranges = count,
                bytes = total_bytes,
                "learned startup pre-COW ranges for snapshot"
            );
        }
    }
}

fn pre_fault_body(ranges: &[(u64, u64)]) -> Result<PreFaultMemoryRequest> {
    let ranges = ranges
        .iter()
        .map(|&(gpa, size)| {
            Ok(PreFaultMemoryRange::new(
                i64::try_from(gpa).context("pre-fault gpa exceeds i64")?,
                i64::try_from(size).context("pre-fault size exceeds i64")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PreFaultMemoryRequest::new(ranges))
}

pub(super) async fn pre_fault_memory(
    client: UnixSocketClient,
    ranges: Vec<(u64, u64)>,
) -> Result<()> {
    let body = pre_fault_body(&ranges)?;
    client
        .request_no_content(Method::PUT, "/vm/pre-fault-memory", Some(&body))
        .await
        .context("Failed to pre-fault guest memory ranges")
}

async fn sample_dirty_pages(
    client: &UnixSocketClient,
    max_window_pages: usize,
) -> Option<BTreeSet<u64>> {
    let regions: Vec<GuestRegionUffdMapping> = client
        .request(Method::GET, "/vm/guest-memory-regions", None::<&()>)
        .await
        .ok()?;
    let regions: Vec<(u64, u64, u64)> = regions
        .into_iter()
        .filter_map(|r| {
            Some((
                u64::try_from(r.offset).ok()?,
                u64::try_from(r.size).ok()?,
                u64::try_from(r.guest_phys_addr).ok()?,
            ))
        })
        .collect();

    // Firecracker's dirty-ranges GET uses non-clearing preservation semantics
    // (dirty bits are restored after read), so sampling on a running VM does not
    // consume dirty pages needed by a later snapshot capture.
    let dirty: DirtyMemoryRanges = client
        .request(Method::GET, "/vm/dirty-memory-ranges", None::<&()>)
        .await
        .ok()?;
    let dirty_ranges: Vec<(u64, u64)> = dirty
        .ranges
        .into_iter()
        .filter_map(|r| {
            let len = u64::try_from(r.length).ok()?;
            if len == 0 {
                return None;
            }
            Some((u64::try_from(r.image_offset).ok()?, len))
        })
        .collect();

    tokio::task::spawn_blocking(move || {
        let gpa_ranges = gpa_ranges_from_image_ranges(&dirty_ranges, &regions);
        pages_from_gpa_ranges(&gpa_ranges, max_window_pages)
    })
    .await
    .ok()
    .flatten()
}

fn pages_from_gpa_ranges(
    gpa_ranges: &[(u64, u64)],
    max_window_pages: usize,
) -> Option<BTreeSet<u64>> {
    let mut total_pages: u64 = 0;
    for &(_, len) in gpa_ranges {
        total_pages = total_pages.checked_add(len / PAGE_SIZE)?;
        if total_pages > max_window_pages as u64 {
            return None;
        }
    }

    let mut pages = BTreeSet::new();
    for &(gpa, len) in gpa_ranges {
        let first = gpa / PAGE_SIZE;
        for idx in 0..(len / PAGE_SIZE) {
            pages.insert(first + idx);
        }
    }
    Some(pages)
}

/// Convert image-offset dirty intervals into GPA ranges using region image offsets.
/// `regions` items are `(image_offset, size_bytes, gpa_base)`.
fn gpa_ranges_from_image_ranges(
    dirty: &[(u64, u64)],
    regions: &[(u64, u64, u64)],
) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for &(d_off, d_len) in dirty {
        let Some(d_end) = d_off.checked_add(d_len) else {
            continue;
        };
        for &(r_off, r_size, gpa_base) in regions {
            let Some(r_end) = r_off.checked_add(r_size) else {
                continue;
            };
            let lo = d_off.max(r_off);
            let hi = d_end.min(r_end);
            if hi > lo {
                out.push((gpa_base + (lo - r_off), hi - lo));
            }
        }
    }
    merge_ranges(out)
}

fn merge_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.retain(|(_, len)| *len > 0);
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (start, len) in ranges {
        if let Some(last) = merged.last_mut() {
            let last_end = last.0.saturating_add(last.1);
            if start <= last_end {
                let new_end = last_end.max(start.saturating_add(len));
                last.1 = new_end - last.0;
                continue;
            }
        }
        merged.push((start, len));
    }
    merged
}

fn compute_precow_ranges(
    windows: &VecDeque<BTreeSet<u64>>,
    min_hits: usize,
    max_pages: usize,
    max_ranges: usize,
) -> Vec<(u64, u64)> {
    if windows.is_empty() || max_pages == 0 || max_ranges == 0 {
        return Vec::new();
    }
    let mut counts: HashMap<u64, usize> = HashMap::new();
    for w in windows {
        for &gfn in w {
            *counts.entry(gfn).or_insert(0) += 1;
        }
    }
    let mut candidates: Vec<(u64, usize)> = counts
        .into_iter()
        .filter(|(_, hits)| *hits >= min_hits)
        .collect();
    candidates.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    candidates.truncate(max_pages);

    candidates.sort_unstable_by_key(|(gfn, _)| *gfn);
    let mut runs: Vec<(u64, u64, usize)> = Vec::new();
    for (gfn, hits) in candidates {
        let gpa = gfn * PAGE_SIZE;
        if let Some(last) = runs.last_mut() {
            if last.0 + last.1 == gpa {
                last.1 += PAGE_SIZE;
                last.2 += hits;
                continue;
            }
        }
        runs.push((gpa, PAGE_SIZE, hits));
    }

    if runs.len() > max_ranges {
        runs.sort_unstable_by(|a, b| {
            b.2.cmp(&a.2)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| a.0.cmp(&b.0))
        });
        runs.truncate(max_ranges);
        runs.sort_unstable_by_key(|r| r.0);
    }
    runs.into_iter().map(|(gpa, len, _)| (gpa, len)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> MemoryStartupPrecowConfig {
        MemoryStartupPrecowConfig {
            enabled: true,
            profile_windows: 2,
            min_window_hits: 2,
            max_pages: 1024,
            max_ranges: 256,
            max_window_pages: 8192,
            max_attempts: 3,
            learn_timeout_ms: 200,
            apply_timeout_ms: 100,
            max_concurrent_applies: 4,
        }
    }

    #[test]
    fn image_ranges_respect_gpa_holes_between_regions() {
        let regions = vec![(0, 0x4000, 0x8000_0000), (0x4000, 0x4000, 0x9000_0000)];
        let dirty = vec![(0x3000, 0x2000), (0x2000, 0x1000)];
        let ranges = gpa_ranges_from_image_ranges(&dirty, &regions);
        assert_eq!(ranges, vec![(0x8000_2000, 0x2000), (0x9000_0000, 0x1000)]);
    }

    #[test]
    fn compute_ranges_filters_frequency_and_merges_adjacent_pages() {
        let mut w1 = BTreeSet::new();
        w1.extend([10, 11, 12, 50]);
        let mut w2 = BTreeSet::new();
        w2.extend([10, 11, 12, 51]);
        let mut w3 = BTreeSet::new();
        w3.extend([10, 11, 12, 52]);
        let windows = VecDeque::from(vec![w1, w2, w3]);

        let ranges = compute_precow_ranges(&windows, 2, 1024, 16);
        assert_eq!(ranges, vec![(10 * PAGE_SIZE, 3 * PAGE_SIZE)]);

        let capped = compute_precow_ranges(&windows, 2, 2, 16);
        assert_eq!(capped, vec![(10 * PAGE_SIZE, 2 * PAGE_SIZE)]);
    }

    #[test]
    fn compute_ranges_caps_range_count_deterministically() {
        let mut w1 = BTreeSet::new();
        w1.extend([1, 10, 11, 20, 21, 22]);
        let windows = VecDeque::from(vec![w1]);
        let ranges = compute_precow_ranges(&windows, 1, 64, 2);
        assert_eq!(
            ranges,
            vec![
                (10 * PAGE_SIZE, 2 * PAGE_SIZE),
                (20 * PAGE_SIZE, 3 * PAGE_SIZE)
            ]
        );
    }

    #[test]
    fn compute_ranges_truncates_by_hit_value_not_just_length() {
        let mut w1 = BTreeSet::new();
        w1.extend([100, 101, 102, 103, 104, 105, 106, 107, 200, 201, 202]);
        let mut w_other = BTreeSet::new();
        w_other.extend([200, 201, 202]);
        let windows = VecDeque::from(vec![w1.clone(), w_other.clone(), w_other.clone(), w_other]);

        let ranges = compute_precow_ranges(&windows, 1, 64, 1);
        assert_eq!(ranges, vec![(200 * PAGE_SIZE, 3 * PAGE_SIZE)]);
    }

    #[test]
    fn pages_from_gpa_ranges_checks_budget_before_expanding() {
        let ranges = vec![(0x8000_0000, 200 * PAGE_SIZE)];
        assert!(pages_from_gpa_ranges(&ranges, 100).is_none());
        assert!(pages_from_gpa_ranges(&ranges, 0).is_none());
        let pages = pages_from_gpa_ranges(&ranges, 200).expect("fits budget");
        assert_eq!(pages.len(), 200);
    }

    #[test]
    fn cache_entry_bounds_attempts_and_releases_windows_after_publish() {
        let cfg = test_cfg();
        let mut entry = CacheEntry::default();

        for i in 0..cfg.max_attempts {
            assert!(entry.begin_attempt(&cfg), "attempt {i} within budget");
            assert!(entry.finish_attempt(None, &cfg).is_none());
        }
        assert!(entry.learn_disabled);
        assert!(entry.windows.is_empty());
        assert!(!entry.begin_attempt(&cfg));

        let mut entry = CacheEntry::default();
        for _ in 0..2 {
            assert!(entry.begin_attempt(&cfg));
            let mut pages = BTreeSet::new();
            pages.extend([1u64, 2, 3]);
            if let Some(windows) = entry.finish_attempt(Some(pages), &cfg) {
                let ranges = compute_precow_ranges(
                    &windows,
                    cfg.min_window_hits,
                    cfg.max_pages,
                    cfg.max_ranges,
                );
                entry.complete_publish(ranges);
            }
        }
        assert!(entry.ranges.is_some());
        assert!(entry.windows.is_empty(), "raw windows freed after publish");
        assert!(!entry.begin_attempt(&cfg));
    }

    #[test]
    fn concurrent_budget_exhaustion_waits_for_pending_samples() {
        let mut cfg = test_cfg();
        cfg.profile_windows = 2;
        cfg.max_attempts = 2;
        let entry = Arc::new(Mutex::new(CacheEntry::default()));

        assert!(lock_entry(&entry).begin_attempt(&cfg));
        assert!(lock_entry(&entry).begin_attempt(&cfg));
        assert!(
            !lock_entry(&entry).begin_attempt(&cfg),
            "third caller rejected while both attempts pending"
        );
        assert_eq!(lock_entry(&entry).windows.len(), 0);
        assert!(!lock_entry(&entry).learn_disabled);

        let g1 = PendingGuard {
            entry: Arc::clone(&entry),
            armed: true,
        };
        let g2 = PendingGuard {
            entry: Arc::clone(&entry),
            armed: true,
        };
        let mut p1 = BTreeSet::new();
        p1.extend([10u64, 11]);
        assert!(g1.finish(Some(p1), &cfg).is_none());
        assert!(!lock_entry(&entry).learn_disabled);
        assert_eq!(lock_entry(&entry).pending, 1);

        let mut p2 = BTreeSet::new();
        p2.extend([10u64, 12]);
        let windows = g2.finish(Some(p2), &cfg).expect("second window publishes");
        assert_eq!(windows.len(), 2);
        assert_eq!(lock_entry(&entry).pending, 0);
        let ranges = compute_precow_ranges(&windows, 1, 64, 16);
        lock_entry(&entry).complete_publish(ranges);
        assert!(lock_entry(&entry)
            .ranges
            .as_ref()
            .is_some_and(|r| !r.is_empty()));
    }

    #[test]
    fn publish_guard_clears_publishing_on_drop() {
        let entry = Arc::new(Mutex::new(CacheEntry::default()));
        {
            let _guard = {
                lock_entry(&entry).publishing = true;
                PublishGuard {
                    entry: Arc::clone(&entry),
                    completed: false,
                }
            };
            assert!(lock_entry(&entry).publishing);
        }
        assert!(!lock_entry(&entry).publishing);
        assert!(lock_entry(&entry).begin_attempt(&test_cfg()));
    }

    #[test]
    fn pre_fault_request_body_serializes_gpa_ranges() {
        let body = pre_fault_body(&[(0x8000_0000, 3 * 4096)]).expect("body");
        let value = serde_json::to_value(body).expect("serialize pre-fault request");
        assert_eq!(
            value,
            serde_json::json!({"ranges": [{"gpa": 0x8000_0000u64, "size": 12288}]})
        );
    }

    #[test]
    fn pending_guard_releases_slot_on_drop() {
        let entry = Arc::new(Mutex::new(CacheEntry::default()));
        {
            {
                let mut state = lock_entry(&entry);
                assert!(state.begin_attempt(&test_cfg()));
            }
            let _guard = PendingGuard {
                entry: Arc::clone(&entry),
                armed: true,
            };
        }
        assert_eq!(lock_entry(&entry).pending, 0);
    }

    #[test]
    fn cache_evicts_oldest_entry_and_bounds_concurrent_inserts() {
        let map = Arc::new(DashMap::new());
        for (i, key) in ["k0", "k1", "k2", "k3"].into_iter().enumerate() {
            let e = get_or_insert_entry_in(&map, key, 4);
            lock_entry(&e).last_used = Instant::now() - Duration::from_secs(3600 - i as u64);
        }
        get_or_insert_entry_in(&map, "k4", 4);
        assert_eq!(map.len(), 4);
        assert!(!map.contains_key("k0"), "oldest entry evicted");
        assert!(map.contains_key("k4"));

        let mut handles = Vec::new();
        for t in 0..8 {
            let map = Arc::clone(&map);
            handles.push(std::thread::spawn(move || {
                for i in 0..20 {
                    let key = format!("t{t}-k{i}");
                    get_or_insert_entry_in(&map, &key, 16);
                    assert!(map.len() <= 16, "cache never exceeds cap");
                }
            }));
        }
        for h in handles {
            h.join().expect("thread join");
        }
        assert!(map.len() <= 16);
    }

    #[test]
    fn cache_key_includes_file_fingerprint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let vm = dir.path().join("vm_state.bin");
        let mem = dir.path().join("mem_image.json");
        std::fs::write(&vm, b"1234").expect("write vm");
        std::fs::write(&mem, b"{}").expect("write mem");
        let k1 = cache_key(&vm, &mem);
        std::fs::write(&vm, b"123456789").expect("rewrite vm larger");
        let k2 = cache_key(&vm, &mem);
        assert_ne!(k1, k2, "size change must invalidate cache key");
    }

    #[test]
    fn precow_slot_guard_bounds_concurrency_and_releases_on_drop() {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        COUNTER.store(0, Ordering::SeqCst);
        let g1 = try_acquire_slot(&COUNTER, 2).expect("first slot");
        let g2 = try_acquire_slot(&COUNTER, 2).expect("second slot");
        assert!(
            try_acquire_slot(&COUNTER, 2).is_none(),
            "third over cap skipped"
        );
        drop(g1);
        let g3 = try_acquire_slot(&COUNTER, 2).expect("slot released after drop");
        drop(g2);
        drop(g3);
        assert_eq!(COUNTER.load(Ordering::SeqCst), 0);
    }
}
