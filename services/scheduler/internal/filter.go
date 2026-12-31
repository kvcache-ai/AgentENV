package scheduler

import (
	"math/bits"

	"agentenv/services/shared/config"
)

// FilterByResourceLimit removes nodes that exceed any configured resource
// threshold. Nodes without a heartbeat snapshot are always kept (they have no
// metrics to evaluate). A nil limit disables all filtering.
func FilterByResourceLimit(nodes []RichNode, limit *config.NodeResourceLimit) []RichNode {
	if limit == nil {
		return nodes
	}

	result := make([]RichNode, 0, len(nodes))
	for _, n := range nodes {
		if n.Snapshot == nil {
			// No heartbeat yet — cannot evaluate limits; keep the node.
			result = append(result, n)
			continue
		}
		if !withinLimit(n, limit) {
			continue
		}
		result = append(result, n)
	}
	return result
}

func withinLimit(n RichNode, limit *config.NodeResourceLimit) bool {
	s := n.Snapshot

	if limit.MaxSandboxCount != nil && s.SandboxCount > *limit.MaxSandboxCount {
		return false
	}
	if limit.MaxSandboxStartingCount != nil && s.SandboxStartingCount > *limit.MaxSandboxStartingCount {
		return false
	}
	if limit.MaxCPUUsedPercent != nil && s.CpuPercent > *limit.MaxCPUUsedPercent {
		return false
	}
	if limit.MaxCPUAllocatedPercent != nil &&
		exceedsPercent(uint64(s.AllocatedCpu), uint64(s.CpuCount), *limit.MaxCPUAllocatedPercent) {
		return false
	}
	if limit.MaxMemoryUsedPercent != nil &&
		exceedsPercent(s.MemoryUsedBytes, s.MemoryTotalBytes, *limit.MaxMemoryUsedPercent) {
		return false
	}
	if limit.MaxMemoryAllocatedPercent != nil &&
		exceedsPercent(s.AllocatedMemoryBytes, s.MemoryTotalBytes, *limit.MaxMemoryAllocatedPercent) {
		return false
	}

	// "Including paused" ceilings sum the active running set with the paused
	// reservations reported in the snapshot. A node exceeding any of these is
	// dropped from scheduling candidates regardless of whether the active-only
	// counters are within limits.
	if limit.MaxSandboxCountIncludingPaused != nil {
		total := s.SandboxCount + s.PausedSandboxCount
		if total > *limit.MaxSandboxCountIncludingPaused {
			return false
		}
	}
	if limit.MaxAllocatedCPUIncludingPaused != nil {
		total := s.AllocatedCpu + s.PausedAllocatedCpu
		if total > *limit.MaxAllocatedCPUIncludingPaused {
			return false
		}
	}
	if limit.MaxAllocatedMemoryBytesIncludingPaused != nil {
		total := s.AllocatedMemoryBytes + s.PausedAllocatedMemoryBytes
		if total > *limit.MaxAllocatedMemoryBytesIncludingPaused {
			return false
		}
	}
	return true
}

func exceedsPercent(value, capacity uint64, limit uint32) bool {
	if capacity == 0 {
		return false
	}
	// Compare value/capacity to limit/100 without rounding or overflowing.
	valueHi, valueLo := bits.Mul64(value, 100)
	limitHi, limitLo := bits.Mul64(capacity, uint64(limit))
	return valueHi > limitHi || (valueHi == limitHi && valueLo > limitLo)
}
