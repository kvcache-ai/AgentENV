//! Simple incremental dirty-memory CLEAR policy for Firecracker memory snapshots.
//!
//! Clears KVM dirty-page tracking after each dirty snapshot unless at least
//! `max_overlap_ratio` of the current dirty pages overlap with the previous
//! cleared capture, in which case one capture is skipped and the next dirty
//! capture resumes CLEAR.

use firecracker_client::models::DirtyMemoryRanges;

pub(super) const DEFAULT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO: f64 = 0.75;

const PAGE_SIZE_BYTES: u64 = 4096;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum ClearState {
    #[default]
    Idle,
    PendingClear,
    /// A CLEAR failed or was cancelled; the KVM dirty log is no longer trusted.
    BaselinePoisoned,
}

#[derive(Debug)]
pub(super) struct ClearPolicy {
    active: bool,
    max_overlap_ratio: f64,
    prev_dirty: Vec<u64>,
    state: ClearState,
}

impl ClearPolicy {
    pub(super) fn new(enabled: bool, max_overlap_ratio: f64) -> Self {
        Self {
            active: enabled,
            max_overlap_ratio,
            prev_dirty: Vec::new(),
            state: ClearState::Idle,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.active
    }

    pub(super) fn state(&self) -> ClearState {
        self.state
    }

    pub(super) fn reset(&mut self) {
        self.state = ClearState::Idle;
        self.prev_dirty.clear();
    }

    pub(super) fn revoke_pending_clear(&mut self) {
        if self.state == ClearState::PendingClear {
            self.state = ClearState::Idle;
        }
    }

    /// Poisons the baseline before CLEAR is sent so a cancelled request
    /// cannot resume a VM with a partially cleared dirty log.
    pub(super) fn begin_clear(&mut self) -> bool {
        if self.state != ClearState::PendingClear {
            return false;
        }
        self.state = ClearState::BaselinePoisoned;
        true
    }

    pub(super) fn finish_clear(&mut self) {
        self.state = ClearState::Idle;
    }

    /// Permanently disable CLEAR on this sandbox when Firecracker does not
    /// expose `PUT /vm/dirty-memory-ranges/clear`.
    pub(super) fn mark_unsupported(&mut self) {
        self.active = false;
        self.state = ClearState::Idle;
        self.prev_dirty.clear();
        self.prev_dirty.shrink_to_fit();
    }

    #[cfg(test)]
    pub(super) fn set_state_for_test(&mut self, state: ClearState) {
        self.state = state;
    }

    /// Decide whether this capture should advance the runtime memory baseline
    /// and CLEAR KVM dirty tracking on resume, without mutating policy state.
    pub(super) fn should_clear(&self, dirty: &DirtyMemoryRanges) -> bool {
        if !self.active {
            return false;
        }
        let mut dirty_pages = 0u64;
        let mut overlap_pages = 0u64;
        for (start, end) in dirty_page_ranges(dirty) {
            dirty_pages = dirty_pages.saturating_add(end - start);
            overlap_pages =
                overlap_pages.saturating_add(count_overlap(&self.prev_dirty, start, end));
        }
        if dirty_pages == 0 {
            return false;
        }
        (overlap_pages as f64 / dirty_pages as f64) < self.max_overlap_ratio
    }

    /// Commit policy state after a snapshot capture succeeds.
    pub(super) fn commit(&mut self, dirty: &DirtyMemoryRanges, cleared: bool) {
        if cleared {
            self.state = ClearState::PendingClear;
        }
        if !self.active || dirty_page_ranges(dirty).next().is_none() {
            return;
        }
        if cleared {
            self.prev_dirty.fill(0);
            for (start, end) in dirty_page_ranges(dirty) {
                set_range(&mut self.prev_dirty, start, end);
            }
        } else {
            // Clearing history guarantees the next non-empty capture sees 0
            // overlap and resumes CLEAR (configured ratio is always > 0).
            self.prev_dirty.clear();
        }
    }
}

fn dirty_page_ranges(dirty: &DirtyMemoryRanges) -> impl Iterator<Item = (u64, u64)> + '_ {
    let page_size = u64::try_from(dirty.page_size)
        .ok()
        .filter(|&size| size > 0)
        .unwrap_or(PAGE_SIZE_BYTES);
    dirty.ranges.iter().filter_map(move |range| {
        if range.image_offset < 0 || range.length <= 0 {
            return None;
        }
        let start = (range.image_offset as u64) / page_size;
        let pages = (range.length as u64).div_ceil(page_size);
        let end = start.checked_add(pages)?;
        (start < end).then_some((start, end))
    })
}

fn word_masks(start: u64, end: u64) -> (usize, usize, u64, u64) {
    let first_word = (start / 64) as usize;
    let last_word = ((end - 1) / 64) as usize;
    let first_mask = !0u64 << (start % 64);
    let last_mask = !0u64 >> (63 - ((end - 1) % 64));
    (first_word, last_word, first_mask, last_mask)
}

fn count_overlap(bitmap: &[u64], start: u64, end: u64) -> u64 {
    if bitmap.is_empty() || start >= end {
        return 0;
    }
    let (first_word, last_word, first_mask, last_mask) = word_masks(start, end);
    if first_word >= bitmap.len() {
        return 0;
    }
    if first_word == last_word {
        return u64::from((bitmap[first_word] & first_mask & last_mask).count_ones());
    }
    let mut total = u64::from((bitmap[first_word] & first_mask).count_ones());
    let mid_end = last_word.min(bitmap.len());
    for &word in &bitmap[(first_word + 1)..mid_end] {
        total = total.saturating_add(u64::from(word.count_ones()));
    }
    if last_word < bitmap.len() {
        total = total.saturating_add(u64::from((bitmap[last_word] & last_mask).count_ones()));
    }
    total
}

fn set_range(bitmap: &mut Vec<u64>, start: u64, end: u64) {
    if start >= end {
        return;
    }
    let (first_word, last_word, first_mask, last_mask) = word_masks(start, end);
    if last_word >= bitmap.len() {
        bitmap.resize(last_word + 1, 0);
    }
    if first_word == last_word {
        bitmap[first_word] |= first_mask & last_mask;
        return;
    }
    bitmap[first_word] |= first_mask;
    bitmap[(first_word + 1)..last_word].fill(!0u64);
    bitmap[last_word] |= last_mask;
}

#[cfg(test)]
mod tests {
    use super::*;
    use firecracker_client::models::DirtyMemoryRange;

    fn ranges(page_ranges: &[(u64, u64)]) -> DirtyMemoryRanges {
        DirtyMemoryRanges {
            page_size: PAGE_SIZE_BYTES as i32,
            memory_size: 1024 * PAGE_SIZE_BYTES as i64,
            ranges: page_ranges
                .iter()
                .map(|&(start, count)| DirtyMemoryRange {
                    base_host_virt_addr: 0,
                    image_offset: (start * PAGE_SIZE_BYTES) as i64,
                    length: (count * PAGE_SIZE_BYTES) as i64,
                })
                .collect(),
        }
    }

    #[test]
    fn skips_one_capture_at_75_percent_overlap_then_resumes_clearing() {
        let mut policy = ClearPolicy::new(true, DEFAULT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO);
        let first = ranges(&[(0, 100)]);
        assert!(policy.should_clear(&first));
        policy.commit(&first, true);

        // 75/100 overlap hits the threshold -> skip one capture.
        let hot = ranges(&[(0, 75), (200, 25)]);
        assert!(!policy.should_clear(&hot));
        policy.commit(&hot, false);

        // Next dirty capture resumes clearing unconditionally.
        assert!(policy.should_clear(&hot));
        policy.commit(&hot, true);

        // 74/100 overlap stays below 75% -> keeps clearing.
        let below = ranges(&[(0, 74), (300, 26)]);
        assert!(policy.should_clear(&below));
    }

    #[test]
    fn clean_capture_disabled_and_unsupported_do_not_clear() {
        let mut policy = ClearPolicy::new(true, DEFAULT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO);
        let empty = ranges(&[]);
        let pages = ranges(&[(63, 66)]); // crosses multiple 64-page bitmap words
        assert!(!policy.should_clear(&empty));
        policy.commit(&empty, false);
        assert!(policy.should_clear(&pages));
        policy.commit(&pages, true);
        // Clean capture after clear must not disturb overlap tracking.
        policy.commit(&empty, false);
        assert!(!policy.should_clear(&pages));

        policy.mark_unsupported();
        assert!(!policy.is_active());
        assert!(!policy.should_clear(&pages));
        assert!(
            !ClearPolicy::new(false, DEFAULT_CLEAR_DIRTY_PAGES_MAX_OVERLAP_RATIO)
                .should_clear(&pages)
        );
    }
}
