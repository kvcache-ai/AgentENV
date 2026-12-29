package scheduler

import (
	"context"
	"fmt"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"github.com/redis/go-redis/v9"
)

const defaultRedisRateLimitPrefix = "agentenv:scheduler:ratelimit"

type redisBucketStore struct {
	client *redis.Client
	script *redis.Script
}

func NewRedisRateLimiter(client *redis.Client) *gcraLimiter {
	return &gcraLimiter{store: &redisBucketStore{client: client, script: redisAdvanceScript}}
}

func (s *redisBucketStore) tryAdvance(ctx context.Context, bucket, dedup string, _ int64, step bucketStep) (bucketResult, error) {
	const prefix = defaultRedisRateLimitPrefix
	keys := []string{prefix + ":tat:" + bucket, "", ""}
	// Only fractional intervals need a sidecar. Keep the integer deadline
	// readable by schedulers from before the rolling upgrade.
	if step.fraction != 0 {
		keys[1] = prefix + ":credit:" + bucket
	}
	if dedup != "" {
		keys[2] = prefix + ":dedup:" + bucket + ":" + dedup
	}
	callCtx, cancel := context.WithTimeout(ctx, defaultRedisOperationTimeout)
	defer cancel()

	values, err := s.script.Run(callCtx, s.client, keys, step.scale, step.wholeUs, step.fraction, step.ceilingUs,
		(2 * time.Second).Milliseconds(), defaultRateLimitDedupTTL.Milliseconds()).Int64Slice()
	if err != nil {
		return bucketResult{}, fmt.Errorf("redis advance rate limit: %w", err)
	}
	switch len(values) {
	case 4:
		result := bucketResult{scale: values[0], beforeUs: values[1], candidateUs: values[2], credit: values[3]}
		if result.scale <= 0 || result.scale > maxRatePerSecond || result.beforeUs < 0 ||
			result.candidateUs < result.beforeUs || result.credit < 0 || result.credit >= result.scale {
			return bucketResult{}, fmt.Errorf("invalid redis bucket reading: %v", values)
		}
		return result, nil
	case 5:
		// Pre-upgrade v1 dedup entries expire in at most 60 seconds.
		return bucketResult{legacy: &schedulerv1.CheckRateLimitResponse{
			Allowed: values[0] == 1, Limit: uint64(values[1]), Remaining: uint64(values[2]),
			ResetAfterSecs: uint64(values[3]), RetryAfterSecs: uint64(values[4]),
		}}, nil
	default:
		return bucketResult{}, fmt.Errorf("unexpected redis bucket response length %d", len(values))
	}
}

const redisTimeSource = `
local clock = redis.call("TIME")
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
`

// This is a conditional increment, with optional replay of a prior
// result. The caller supplies all units and bounds and derives all headers.
// Lua 5.1 tostring truncates to 14 significant digits, so format large
// integers explicitly before storing them.
const redisAdvanceSource = `
local key, credit_key, dedup = KEYS[1], KEYS[2], KEYS[3]
local scale, whole, fraction, ceiling = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
if dedup ~= "" then
  local hit = redis.call("HMGET", dedup, "l", "before", "candidate", "credit", "a", "rem", "res", "ret")
  if hit[2] then return {hit[1], hit[2], hit[3], hit[4]} end
  if hit[5] then return {hit[5], hit[1], hit[6], hit[7], hit[8]} end
end

local raw = redis.call("GET", key)
local before = math.max(0, (tonumber(raw) or now) - now)
local credit = 0
if before > 0 and credit_key ~= "" then
  local c = redis.call("HMGET", credit_key, "tat", "scale", "credit")
  if c[1] == raw and c[2] == ARGV[1] then credit = tonumber(c[3]) end
end

local candidate = before + whole
credit = credit - fraction
if credit < 0 then
  candidate = candidate + 1
  credit = credit + scale
end
if candidate <= ceiling then
  local tat = string.format("%.0f", now + candidate)
  redis.call("SET", key, tat, "PX", ARGV[5])
  if credit_key ~= "" then
    redis.call("HSET", credit_key, "tat", tat, "scale", ARGV[1], "credit", credit)
    redis.call("PEXPIRE", credit_key, ARGV[5])
  end
end
if dedup ~= "" then
  redis.call("HSET", dedup, "l", ARGV[1], "before", string.format("%.0f", before),
             "candidate", string.format("%.0f", candidate), "credit", credit)
  redis.call("PEXPIRE", dedup, ARGV[6])
end
return {scale, before, candidate, credit}
`

var redisAdvanceScript = redis.NewScript(redisTimeSource + redisAdvanceSource)
