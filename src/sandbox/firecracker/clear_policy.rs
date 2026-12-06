//! Dynamic incremental dirty-memory CLEAR policy for Local Firecracker snapshots.
//!
//! Uses a segmented 8-capture observation window (`EstablishBaseline` ->
//! `Observing` -> `CumulativeFallback`) comparing exported pages over the same
//! 8-capture interval with CLEAR (`I = sum |B_j|`) versus counterfactual
//! cumulative exports (`C = sum |union_{i<=j} B_i|`). When `C > 0` and
//! `I / C >= max_ratio`, the 8th capture still commits and clears so the ensuing
//! `CumulativeFallback` starts from a clean bitmap before probing again.

use firecracker_client::models::DirtyMemoryRanges;

pub(super) const DEFAULT_INCREMENTAL_LOCAL_CLEAR_MAX_RATIO: f64 = 0.65;
pub(super) const DEFAULT_INCREMENTAL_LOCAL_CLEAR_FALLBACK_CAPTURES: u32 = 8;

const PAGE_SIZE_BYTES: u64 = 4096;
const OBSERVATION_WINDOW_CAPTURES: u8 = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ClearPolicyState {
    EstablishBaseline {
        is_probe: bool,
    },
    Observing {
        count: u8,
        incremental_total: u64,
        cumulative_total: u64,
    },
    CumulativeFallback {
        remaining: u32,
    },
}

impl ClearPolicyState {
    const fn observing() -> Self {
        Self::Observing {
            count: 0,
            incremental_total: 0,
            cumulative_total: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ClearDecisionReason {
    Disabled,
    Unsupported,
    IncrementalClear,
    ProbeClear,
    LayerGuardAdvance,
    CumulativeFallback,
}

impl ClearDecisionReason {
    fn as_metric_label(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Unsupported => "unsupported",
            Self::IncrementalClear => "clear",
            Self::ProbeClear => "probe_clear",
            Self::LayerGuardAdvance => "layer_guard_advance",
            Self::CumulativeFallback => "cumulative_fallback",
        }
    }

    fn record_metric(self) {
        metrics::counter!(
            "agentenv_memory_snapshot_clear_decisions_total",
            "decision" => self.as_metric_label(),
        )
        .increment(1);
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct LocalClearPlan {
    pub(super) advance_baseline: bool,
    pub(super) clear_after: bool,
    pub(super) reason: ClearDecisionReason,
    dirty_pages: u64,
}

impl LocalClearPlan {
    const fn inactive(reason: ClearDecisionReason) -> Self {
        Self {
            advance_baseline: false,
            clear_after: false,
            reason,
            dirty_pages: 0,
        }
    }
}

#[derive(Debug)]
pub(super) struct DynamicClearPolicy {
    enabled: bool,
    max_ratio: f64,
    fallback_captures: u32,
    supported: bool,
    state: ClearPolicyState,
    window_union: Vec<u64>,
    window_union_pages: u64,
}

impl DynamicClearPolicy {
    pub(super) fn new(enabled: bool, max_ratio: f64, fallback_captures: u32) -> Self {
        Self {
            enabled,
            max_ratio,
            fallback_captures: fallback_captures.max(1),
            supported: true,
            state: ClearPolicyState::EstablishBaseline { is_probe: false },
            window_union: Vec::new(),
            window_union_pages: 0,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.enabled && self.supported
    }

    /// Reset per-process window state when the Firecracker process stops or
    /// starts fresh from a snapshot.
    pub(super) fn reset(&mut self) {
        self.state = ClearPolicyState::EstablishBaseline { is_probe: false };
        self.clear_window();
    }

    /// Permanently disable CLEAR on this sandbox when the host Firecracker
    /// binary does not expose `PUT /vm/dirty-memory-ranges/clear`.
    pub(super) fn mark_unsupported(&mut self) {
        self.supported = false;
        self.reset();
        self.window_union.shrink_to_fit();
        ClearDecisionReason::Unsupported.record_metric();
    }

    /// Compute the CLEAR plan in O(#dirty_ranges) without mutating state.
    /// Call [`Self::commit_local_capture`] only after capture succeeds.
    pub(super) fn plan_local_capture(
        &self,
        dirty: &DirtyMemoryRanges,
        would_compact_next_delta: bool,
        pending_paused_upper: bool,
    ) -> LocalClearPlan {
        if !self.enabled {
            return LocalClearPlan::inactive(ClearDecisionReason::Disabled);
        }
        if !self.supported {
            return LocalClearPlan::inactive(ClearDecisionReason::Unsupported);
        }

        let dirty_pages = Self::count_dirty_pages(dirty);
        let has_dirty = dirty_pages > 0;
        let (advance_baseline, clear_after, reason) = match self.state {
            ClearPolicyState::EstablishBaseline { is_probe } => (
                has_dirty,
                has_dirty,
                if is_probe {
                    ClearDecisionReason::ProbeClear
                } else {
                    ClearDecisionReason::IncrementalClear
                },
            ),
            ClearPolicyState::Observing { .. } => {
                (has_dirty, has_dirty, ClearDecisionReason::IncrementalClear)
            }
            ClearPolicyState::CumulativeFallback { .. } => {
                if has_dirty && would_compact_next_delta && !pending_paused_upper {
                    // Compact once into the runtime baseline instead of repeating
                    // non-advancing compactions on every sibling fallback capture.
                    (true, true, ClearDecisionReason::LayerGuardAdvance)
                } else {
                    (false, false, ClearDecisionReason::CumulativeFallback)
                }
            }
        };
        LocalClearPlan {
            advance_baseline,
            clear_after,
            reason,
            dirty_pages,
        }
    }

    /// Commit policy transitions and metrics after a Local snapshot succeeds.
    /// Returns the window ratio `I / C` when an 8-capture window finishes with `C > 0`.
    pub(super) fn commit_local_capture(
        &mut self,
        dirty: &DirtyMemoryRanges,
        plan: &LocalClearPlan,
    ) -> Option<f64> {
        if matches!(
            plan.reason,
            ClearDecisionReason::Disabled | ClearDecisionReason::Unsupported
        ) {
            plan.reason.record_metric();
            return None;
        }

        let mut window_union_bytes = None;
        let mut completed_window_ratio = None;
        match self.state {
            ClearPolicyState::EstablishBaseline { .. } => {
                self.clear_window();
                self.state = ClearPolicyState::observing();
            }
            ClearPolicyState::Observing {
                count,
                incremental_total,
                cumulative_total,
            } => {
                if plan.dirty_pages > 0 {
                    self.absorb_window_pages(dirty);
                }
                let union_pages = self.window_union_pages;
                window_union_bytes = Some(union_pages.saturating_mul(PAGE_SIZE_BYTES));
                let next_inc = incremental_total.saturating_add(plan.dirty_pages);
                let next_cum = cumulative_total.saturating_add(union_pages);
                let next_count = count.saturating_add(1);
                if next_count >= OBSERVATION_WINDOW_CAPTURES {
                    self.clear_window();
                    let ratio =
                        (next_cum > 0).then(|| (next_inc as f64 / next_cum as f64).clamp(0.0, 1.0));
                    completed_window_ratio = ratio;
                    self.state = if ratio.is_some_and(|q| q >= self.max_ratio) {
                        ClearPolicyState::CumulativeFallback {
                            remaining: self.fallback_captures,
                        }
                    } else {
                        ClearPolicyState::observing()
                    };
                } else {
                    self.state = ClearPolicyState::Observing {
                        count: next_count,
                        incremental_total: next_inc,
                        cumulative_total: next_cum,
                    };
                }
            }
            ClearPolicyState::CumulativeFallback { remaining } => {
                if plan.reason == ClearDecisionReason::LayerGuardAdvance {
                    self.clear_window();
                    self.state = ClearPolicyState::observing();
                } else {
                    let next_remaining = remaining.saturating_sub(1);
                    self.state = if next_remaining == 0 {
                        ClearPolicyState::EstablishBaseline { is_probe: true }
                    } else {
                        ClearPolicyState::CumulativeFallback {
                            remaining: next_remaining,
                        }
                    };
                }
            }
        }

        let dirty_bytes = plan.dirty_pages.saturating_mul(PAGE_SIZE_BYTES) as f64;
        metrics::histogram!("agentenv_memory_snapshot_dirty_exported_bytes").record(dirty_bytes);
        if let Some(union_bytes) = window_union_bytes {
            metrics::histogram!("agentenv_memory_snapshot_dirty_incremental_bytes")
                .record(dirty_bytes);
            metrics::histogram!("agentenv_memory_snapshot_dirty_cumulative_bytes")
                .record(union_bytes as f64);
        }
        if let Some(ratio) = completed_window_ratio {
            metrics::histogram!("agentenv_memory_snapshot_dirty_overlap_ratio").record(ratio);
        }
        plan.reason.record_metric();
        completed_window_ratio
    }

    /// Discard any partial window in O(1) after a non-clearing operation
    /// (pause or Distributed snapshot) so the next Local snapshot starts clean.
    pub(super) fn record_dirty_without_clear(&mut self) {
        if self.is_active() {
            self.reset();
        }
    }

    fn clear_window(&mut self) {
        self.window_union.clear();
        self.window_union_pages = 0;
    }

    fn count_dirty_pages(dirty: &DirtyMemoryRanges) -> u64 {
        dirty
            .ranges
            .iter()
            .filter_map(|r| u64::try_from(r.length).ok())
            .fold(0u64, |acc, len| acc.saturating_add(len / PAGE_SIZE_BYTES))
    }

    fn set_word_bits(&mut self, index: usize, mask: u64) {
        let word = &mut self.window_union[index];
        self.window_union_pages += (mask & !*word).count_ones() as u64;
        *word |= mask;
    }

    fn absorb_window_pages(&mut self, dirty: &DirtyMemoryRanges) {
        for range in &dirty.ranges {
            let (Ok(offset), Ok(length)) = (
                u64::try_from(range.image_offset),
                u64::try_from(range.length),
            ) else {
                continue;
            };
            let start_page = offset / PAGE_SIZE_BYTES;
            let page_count = length / PAGE_SIZE_BYTES;
            if page_count == 0 {
                continue;
            }
            let last_page = start_page.saturating_add(page_count - 1);
            let (first_word, last_word) = ((start_page / 64) as usize, (last_page / 64) as usize);
            let (start_bit, end_bit) = ((start_page % 64) as u32, (last_page % 64) as u32);
            if self.window_union.len() <= last_word {
                self.window_union.resize(last_word + 1, 0);
            }
            if first_word == last_word {
                let bits = end_bit - start_bit + 1;
                let mask = if bits == 64 {
                    u64::MAX
                } else {
                    ((1u64 << bits) - 1) << start_bit
                };
                self.set_word_bits(first_word, mask);
            } else {
                self.set_word_bits(first_word, u64::MAX << start_bit);
                for word in &mut self.window_union[(first_word + 1)..last_word] {
                    self.window_union_pages += word.count_zeros() as u64;
                    *word = u64::MAX;
                }
                self.set_word_bits(last_word, u64::MAX >> (63 - end_bit));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use firecracker_client::models::DirtyMemoryRange;

    fn dirty_pages(memory_pages: u64, ranges: &[(u64, u64)]) -> DirtyMemoryRanges {
        DirtyMemoryRanges {
            page_size: PAGE_SIZE_BYTES as i32,
            memory_size: (memory_pages * PAGE_SIZE_BYTES) as i64,
            ranges: ranges
                .iter()
                .filter(|(_, count)| *count > 0)
                .map(|&(start, count)| DirtyMemoryRange {
                    base_host_virt_addr: 0x1000_0000 + (start * PAGE_SIZE_BYTES) as i64,
                    image_offset: (start * PAGE_SIZE_BYTES) as i64,
                    length: (count * PAGE_SIZE_BYTES) as i64,
                })
                .collect(),
        }
    }

    fn dirty_mib(memory_mib: u64, offset_mib: u64, len_mib: u64) -> DirtyMemoryRanges {
        dirty_pages(memory_mib * 256, &[(offset_mib * 256, len_mib * 256)])
    }

    fn step(
        policy: &mut DynamicClearPolicy,
        dirty: &DirtyMemoryRanges,
    ) -> (LocalClearPlan, Option<f64>) {
        let plan = policy.plan_local_capture(dirty, false, false);
        let ratio = policy.commit_local_capture(dirty, &plan);
        (plan, ratio)
    }

    fn new_policy(enabled: bool) -> DynamicClearPolicy {
        DynamicClearPolicy::new(
            enabled,
            DEFAULT_INCREMENTAL_LOCAL_CLEAR_MAX_RATIO,
            DEFAULT_INCREMENTAL_LOCAL_CLEAR_FALLBACK_CAPTURES,
        )
    }

    #[test]
    fn overwrite_window_triggers_fallback_probe_and_ignores_cold_pages() {
        let mut policy = new_policy(true);
        let boot = dirty_mib(512, 0, 200);
        let hot = dirty_mib(512, 200, 10);

        // Round 1 establishes baseline; rounds 2..=9 overwrite the same 10 MiB (q = 1.0).
        let (p1, r1) = step(&mut policy, &boot);
        assert_eq!(p1.reason, ClearDecisionReason::IncrementalClear);
        assert!(p1.advance_baseline && p1.clear_after && r1.is_none());

        for i in 1..=OBSERVATION_WINDOW_CAPTURES {
            let (p, ratio) = step(&mut policy, &hot);
            assert!(p.advance_baseline && p.clear_after);
            if i == OBSERVATION_WINDOW_CAPTURES {
                assert!((ratio.unwrap() - 1.0).abs() < 1e-6);
            } else {
                assert!(ratio.is_none());
            }
        }

        // Next 8 captures stay in cumulative fallback without clearing or growing union.
        for _ in 0..DEFAULT_INCREMENTAL_LOCAL_CLEAR_FALLBACK_CAPTURES {
            let (p, ratio) = step(&mut policy, &boot);
            assert_eq!(p.reason, ClearDecisionReason::CumulativeFallback);
            assert!(!p.advance_baseline && !p.clear_after && ratio.is_none());
            assert!(policy.window_union.is_empty());
        }

        // ProbeClear re-establishes baseline, then 8 disjoint 10 MiB blocks stay Observing.
        let (probe, ratio) = step(&mut policy, &boot);
        assert_eq!(probe.reason, ClearDecisionReason::ProbeClear);
        assert!(probe.advance_baseline && probe.clear_after && ratio.is_none());

        for i in 0..OBSERVATION_WINDOW_CAPTURES {
            let (_, ratio) = step(&mut policy, &dirty_mib(512, u64::from(i) * 10, 10));
            if i + 1 == OBSERVATION_WINDOW_CAPTURES {
                assert!((ratio.unwrap() - (80.0 / 360.0)).abs() < 1e-6);
            }
        }
        assert_eq!(policy.state, ClearPolicyState::observing());

        // Historical 300 MiB boot pages must not dilute a subsequent hot-band overwrite window.
        let mut cold_policy = new_policy(true);
        step(&mut cold_policy, &dirty_mib(512, 0, 300));
        for i in 0..OBSERVATION_WINDOW_CAPTURES {
            let active = dirty_mib(512, if i % 2 == 0 { 300 } else { 310 }, 40);
            let (_, ratio) = step(&mut cold_policy, &active);
            if i + 1 == OBSERVATION_WINDOW_CAPTURES {
                assert!((ratio.unwrap() - (320.0 / 390.0)).abs() < 1e-6);
            }
        }
        assert_eq!(
            cold_policy.plan_local_capture(&boot, false, false).reason,
            ClearDecisionReason::CumulativeFallback
        );
    }

    #[test]
    fn layer_guard_non_local_dirty_and_control_transitions() {
        let hot = dirty_mib(512, 0, 200);
        let mut policy = new_policy(true);

        // Uncommitted plan leaves state untouched.
        let _uncommitted = policy.plan_local_capture(&hot, false, false);
        assert_eq!(
            policy.state,
            ClearPolicyState::EstablishBaseline { is_probe: false }
        );

        // Enter fallback, then verify layer guard waits for pending paused upper.
        for _ in 0..=OBSERVATION_WINDOW_CAPTURES {
            step(&mut policy, &hot);
        }
        let blocked = policy.plan_local_capture(&hot, true, true);
        assert_eq!(blocked.reason, ClearDecisionReason::CumulativeFallback);
        policy.commit_local_capture(&hot, &blocked);

        let guard = policy.plan_local_capture(&hot, true, false);
        assert_eq!(guard.reason, ClearDecisionReason::LayerGuardAdvance);
        assert!(guard.advance_baseline && guard.clear_after);
        policy.commit_local_capture(&hot, &guard);
        assert_eq!(policy.state, ClearPolicyState::observing());

        // Non-local dirty capture discards partial window and re-establishes baseline.
        step(&mut policy, &hot);
        assert!(policy.window_union_pages > 0);
        policy.record_dirty_without_clear();
        assert!(policy.window_union.is_empty() && policy.window_union_pages == 0);
        assert_eq!(
            policy.state,
            ClearPolicyState::EstablishBaseline { is_probe: false }
        );

        // Disabled and sticky Unsupported (preserved across reset).
        let mut disabled = new_policy(false);
        assert_eq!(
            step(&mut disabled, &hot).0.reason,
            ClearDecisionReason::Disabled
        );
        policy.mark_unsupported();
        policy.reset();
        assert_eq!(
            policy.plan_local_capture(&hot, false, false).reason,
            ClearDecisionReason::Unsupported
        );
    }

    #[test]
    fn zero_dirty_and_word_level_union_accounting() {
        let mut policy = new_policy(true);
        let empty = dirty_mib(512, 0, 0);

        for _ in 0..=OBSERVATION_WINDOW_CAPTURES {
            let (p, ratio) = step(&mut policy, &empty);
            assert!(!p.advance_baseline && !p.clear_after && ratio.is_none());
        }
        assert_eq!(policy.state, ClearPolicyState::observing());

        for (ranges, expected) in [
            (&[(0, 1), (5, 5), (63, 1)][..], 7),
            (&[(0, 64)][..], 64),
            (&[(60, 140)][..], 200),
            (&[(199, 61)][..], 260),
        ] {
            step(&mut policy, &dirty_pages(512, ranges));
            assert_eq!(policy.window_union_pages, expected);
        }
    }
}
