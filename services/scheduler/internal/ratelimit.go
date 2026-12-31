package scheduler

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"
)

const (
	defaultRateLimitDedupTTL    = 60 * time.Second
	defaultRateLimitSweepPeriod = 30 * time.Second
	microsPerSecond             = int64(time.Second / time.Microsecond)
	// Bound a one-second bucket to 10^15 ticks on every path, including
	// the standalone Rust limiter.
	maxRatePerSecond = 1_000_000_000
)

// RateLimiter checks per-(team, method, route) limits. Only legacy v1
// fan-outs need to replay a previous check via a dedup key.
type RateLimiter interface {
	Check(ctx context.Context, req *schedulerv1.CheckRateLimitRequest, now time.Time) (*schedulerv1.CheckRateLimitResponse, error)
}

// One tick is 1/scale microseconds. Split the exact interval in Go so the
// stores only add integers and carry the fractional part across increments.
type bucketStep struct {
	scale, wholeUs, fraction, ceilingUs int64
}

func gcraStep(rate int64) bucketStep {
	return bucketStep{
		scale: rate, wholeUs: microsPerSecond / rate,
		fraction: microsPerSecond % rate, ceilingUs: microsPerSecond,
	}
}

type bucketResult struct {
	scale, beforeUs, candidateUs, credit int64
	legacy                               *schedulerv1.CheckRateLimitResponse // pre-upgrade Redis dedup entry
}

// tryAdvance atomically increments the deadline only if the resulting
// delay fits within ceilingUs. Return both delays even if the write failed
// the condition, so the caller can compute reset and retry independently.
type bucketStore interface {
	tryAdvance(ctx context.Context, bucket, dedup string, nowUs int64, step bucketStep) (bucketResult, error)
}

type gcraLimiter struct {
	store bucketStore
}

func rateLimitBucketKey(teamID int64, method, route string) string {
	return strconv.FormatInt(teamID, 10) + ":" + strings.ToUpper(strings.TrimSpace(method)) + ":" + strings.TrimSpace(route)
}

func (l *gcraLimiter) Check(ctx context.Context, req *schedulerv1.CheckRateLimitRequest, now time.Time) (*schedulerv1.CheckRateLimitResponse, error) {
	rate := int64(min(req.GetRatePerSec(), maxRatePerSecond))
	if rate == 0 {
		return &schedulerv1.CheckRateLimitResponse{ResetAfterSecs: 1, RetryAfterSecs: 1}, nil
	}
	bucket := rateLimitBucketKey(req.GetTeamId(), req.GetMethod(), req.GetRoute())
	result, err := l.store.tryAdvance(ctx, bucket, strings.TrimSpace(req.GetDedupKey()), now.UnixMicro(), gcraStep(rate))
	if err != nil || result.legacy != nil {
		return result.legacy, err
	}

	// A v1 replay may predate a policy change. Use the original scale.
	step := gcraStep(result.scale)
	resp := &schedulerv1.CheckRateLimitResponse{Limit: uint64(result.scale)}
	if result.candidateUs <= step.ceilingUs {
		resp.Allowed = true
		// Scale only the remaining space in a one-second bucket. Even a
		// large backwards clock jump cannot overflow the multiplication.
		free := (step.ceilingUs-result.candidateUs)*step.scale + result.credit
		resp.Remaining = uint64(free / microsPerSecond)
		resp.ResetAfterSecs = 1
	} else {
		resp.ResetAfterSecs = ceilSeconds(result.beforeUs)
		resp.RetryAfterSecs = ceilSeconds(result.candidateUs - step.ceilingUs)
	}
	return resp, nil
}

func ceilSeconds(us int64) uint64 {
	return uint64(1 + (us-1)/microsPerSecond)
}

// Keep the theoretical arrival time rounded up to a whole microsecond.
// credit is the sub-microsecond excess, in ticks of the current policy.
// A policy change retains the deadline and drops only this rounding credit.
type deadline struct {
	us, scale, credit int64
}

type dedupEntry struct {
	result    bucketResult
	expiresAt int64
}

type memoryBucketStore struct {
	mu        sync.Mutex
	tats      map[string]deadline
	dedup     map[string]dedupEntry
	lastSweep int64
}

func NewInMemoryRateLimiter() *gcraLimiter {
	return &gcraLimiter{store: &memoryBucketStore{
		tats:  make(map[string]deadline),
		dedup: make(map[string]dedupEntry),
	}}
}

func (s *memoryBucketStore) tryAdvance(_ context.Context, bucket, dedup string, nowUs int64, step bucketStep) (bucketResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if nowUs-s.lastSweep >= defaultRateLimitSweepPeriod.Microseconds() {
		for k, tat := range s.tats {
			if tat.us <= nowUs {
				delete(s.tats, k)
			}
		}
		for k, entry := range s.dedup {
			if entry.expiresAt <= nowUs {
				delete(s.dedup, k)
			}
		}
		s.lastSweep = nowUs
	}

	if dedup != "" {
		dedup = bucket + ":" + dedup
		if cached, ok := s.dedup[dedup]; ok && cached.expiresAt > nowUs {
			return cached.result, nil
		}
	}

	result := bucketResult{scale: step.scale}
	if tat, ok := s.tats[bucket]; ok && tat.us > nowUs {
		result.beforeUs = tat.us - nowUs
		if tat.scale == step.scale {
			result.credit = tat.credit
		}
	}
	result.candidateUs = result.beforeUs + step.wholeUs
	result.credit -= step.fraction
	if result.credit < 0 {
		result.candidateUs++
		result.credit += step.scale
	}
	if result.candidateUs <= step.ceilingUs {
		s.tats[bucket] = deadline{us: nowUs + result.candidateUs, scale: step.scale, credit: result.credit}
	}
	if dedup != "" {
		s.dedup[dedup] = dedupEntry{result: result, expiresAt: nowUs + defaultRateLimitDedupTTL.Microseconds()}
	}
	return result, nil
}
