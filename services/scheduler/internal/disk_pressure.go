package scheduler

import (
	"cmp"
	"maps"
	"math/bits"
	"slices"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"
)

// One accepted node report. Copy the current mount names only on a
// transition so the service can log them outside the registry lock.
type diskReport struct {
	limit           *config.NodeResourceLimit
	fetchedAt       time.Time // zero for a pushed heartbeat
	changed         bool
	pressuredMounts []string
}

// Only mounts that crossed the high watermark need to reach the low one.
// This state belongs to the observed node and is guarded by the registry lock.
type diskPressure struct {
	mounts          map[string]bool
	lastHeartbeatMs int64
}

func (p *diskPressure) update(report *diskReport, snapshot *schedulerv1.NodeSnapshot, now time.Time, ttl time.Duration) {
	// Ingest orders pulls by the scheduler's request start time. Only compare
	// runtime timestamps with other heartbeats, never with the scheduler clock
	// for ordering. A pull must not advance the runtime's watermark.
	if report.fetchedAt.IsZero() {
		ms := snapshot.GetReportedAtUnixMs()
		age := now.Sub(time.UnixMilli(ms))
		if ms <= p.lastHeartbeatMs || age >= ttl || age < -ttl {
			return
		}
		p.lastHeartbeatMs = ms
	} else if now.Sub(report.fetchedAt) >= ttl {
		return
	}
	limit := report.limit
	for _, disk := range snapshot.GetDisks() {
		mount := disk.GetMountPoint()
		used, total := disk.GetUsedBytes(), disk.GetTotalBytes()
		if total == 0 || used > total || !slices.Contains(limit.DiskMountPoints, mount) {
			continue
		}
		if p.mounts[mount] {
			if compareDiskUsage(used, total, *limit.ResumeDiskUsedPercent) > 0 {
				continue
			}
			delete(p.mounts, mount)
		} else {
			if compareDiskUsage(used, total, *limit.MaxDiskUsedPercent) < 0 {
				continue
			}
			if p.mounts == nil {
				p.mounts = make(map[string]bool)
			}
			p.mounts[mount] = true
		}
		report.changed = true
	}
	if report.changed {
		report.pressuredMounts = slices.Sorted(maps.Keys(p.mounts))
	}
}

// Compare used/total with percent/100 without uint64 overflow or rounding
// a sample just above the resume threshold down to it.
func compareDiskUsage(used, total uint64, percent uint32) int {
	hi, lo := bits.Mul64(used, 100)
	targetHi, targetLo := bits.Mul64(total, uint64(percent))
	if hi != targetHi {
		return cmp.Compare(hi, targetHi)
	}
	return cmp.Compare(lo, targetLo)
}
