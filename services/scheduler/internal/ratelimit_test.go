package scheduler

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
)

// Replace only the TIME prologue. The production script cannot take a
// client-supplied clock.
func redisAdvanceAt(now time.Time) *redis.Script {
	return redis.NewScript("local now = " + strconv.FormatInt(now.UnixMicro(), 10) + "\n" + redisAdvanceSource)
}

func TestGCRASharedVectors(t *testing.T) {
	var vectors struct {
		EpochUs int64
		Cases   []struct {
			Name  string
			Steps []struct {
				AtUs                           int64
				Rate                           uint64
				Dedup                          string
				Allowed                        bool
				Limit, Remaining, Reset, Retry uint64
			}
		}
	}
	data, err := os.ReadFile("../../../src/api/testdata/gcra.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, limiter *gcraLimiter) {
		for i, tc := range vectors.Cases {
			t.Run(tc.Name, func(t *testing.T) {
				for j, step := range tc.Steps {
					now := time.UnixMicro(vectors.EpochUs + step.AtUs)
					if store, ok := limiter.store.(*redisBucketStore); ok {
						store.script = redisAdvanceAt(now)
					}
					got, err := limiter.Check(t.Context(), &schedulerv1.CheckRateLimitRequest{
						TeamId: int64(i + 1), Method: "GET", Route: "/sandboxes",
						RatePerSec: step.Rate, DedupKey: step.Dedup,
					}, now)
					want := &schedulerv1.CheckRateLimitResponse{
						Allowed: step.Allowed, Limit: step.Limit, Remaining: step.Remaining,
						ResetAfterSecs: step.Reset, RetryAfterSecs: step.Retry,
					}
					if err != nil || !proto.Equal(got, want) {
						t.Fatalf("step %d at +%dus: got %v, %v, want %v", j, step.AtUs, got, err, want)
					}
				}
			})
		}
	}
	t.Run("memory", func(t *testing.T) { run(t, NewInMemoryRateLimiter()) })
	t.Run("redis", func(t *testing.T) {
		run(t, NewRedisRateLimiter(newRedisBindingStoreForTest(t, time.Minute).Client()))
	})
}

func TestGCRAConcurrentBurst(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	run := func(t *testing.T, limiter *gcraLimiter) {
		const rate, attempts = 7, 64
		req := &schedulerv1.CheckRateLimitRequest{TeamId: 2, Method: "GET", Route: "/sandboxes", RatePerSec: rate}
		start := make(chan struct{})
		results := make(chan *schedulerv1.CheckRateLimitResponse, attempts)
		for range attempts {
			go func() {
				<-start
				resp, err := limiter.Check(t.Context(), req, now)
				if err != nil {
					t.Errorf("check: %v", err)
				}
				results <- resp
			}()
		}
		close(start)
		var counts [rate]int
		for range attempts {
			got := <-results
			if got.GetAllowed() {
				if got.Remaining >= rate {
					t.Fatalf("invalid remaining: %d", got.Remaining)
				}
				counts[got.Remaining]++
			} else if got.GetRetryAfterSecs() != 1 {
				t.Errorf("expected rejection with retry: %v", got)
			}
		}
		for remaining, count := range counts {
			if count != 1 {
				t.Errorf("got %d admissions with %d remaining, want 1", count, remaining)
			}
		}
	}
	t.Run("memory", func(t *testing.T) { run(t, NewInMemoryRateLimiter()) })
	t.Run("redis", func(t *testing.T) {
		client := newRedisBindingStoreForTest(t, time.Minute).Client()
		run(t, &gcraLimiter{store: &redisBucketStore{client: client, script: redisAdvanceAt(now)}})
	})
}

func TestRedisRateLimiterReplaysLegacyDecision(t *testing.T) {
	client := newRedisBindingStoreForTest(t, time.Minute).Client()
	limiter := NewRedisRateLimiter(client)
	ctx := t.Context()
	req := &schedulerv1.CheckRateLimitRequest{TeamId: 2, Method: "GET", Route: "/sandboxes", RatePerSec: 3, DedupKey: "old"}
	bucket := rateLimitBucketKey(req.TeamId, req.Method, req.Route)
	key := defaultRedisRateLimitPrefix + ":dedup:" + bucket + ":old"
	if err := client.HSet(ctx, key, "a", 1, "l", 5, "rem", 2, "res", 1, "ret", 0).Err(); err != nil {
		t.Fatal(err)
	}
	got, err := limiter.Check(ctx, req, time.Now())
	want := &schedulerv1.CheckRateLimitResponse{Allowed: true, Limit: 5, Remaining: 2, ResetAfterSecs: 1}
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("got %v, %v, want %v", got, err, want)
	}
	if n, err := client.Exists(ctx, defaultRedisRateLimitPrefix+":tat:"+bucket).Result(); err != nil || n != 0 {
		t.Fatalf("legacy replay modified bucket: %d, %v", n, err)
	}
}
