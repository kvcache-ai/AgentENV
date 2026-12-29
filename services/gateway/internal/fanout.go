package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
)

const (
	// The gateway strips incoming tokens and issues a v2 receipt only after
	// successful admission. Legacy v1 tokens only identify duplicate requests.
	headerFanoutToken = "x-agentenv-fanout-token"
	fanoutDomainTag   = "aenv-fanout-v2"
	fanoutTokenTTL    = time.Minute
)

var rateLimitResponseHeaders = []string{
	"RateLimit-Limit",
	"RateLimit-Remaining",
	"RateLimit-Reset",
	"Retry-After",
}

// admitFanout runs after local validation but before any ListNodes or LookupNode.
// Keep the decision and policy on this request only. Never retry an ambiguous
// RPC failure: the scheduler may already have spent the token.
func (s *Server) admitFanout(ctx context.Context, w http.ResponseWriter, r *http.Request, teamID int64) (string, bool) {
	check := func(policy *schedulerv1.FanoutPolicy) (*schedulerv1.AdmitFanoutResponse, error) {
		start := time.Now()
		resp, err := s.scheduler.AdmitFanout(ctx, &schedulerv1.AdmitFanoutRequest{
			TeamId: teamID, Method: r.Method, Route: r.URL.Path, Policy: policy,
		})
		recordGatewaySchedulerRPC("AdmitFanout", start, err)
		return resp, err
	}
	resp, err := check(nil)
	if err == nil && resp.GetNeedPolicy() != "" {
		// No charge on a miss. Only the gateway elected by the scheduler
		// performs this lookup, using the original caller's credentials.
		policy, status := s.fetchFanoutPolicy(ctx, r, teamID, resp.GetNeedPolicy())
		if status != 0 {
			s.writeJSONError(w, status, http.StatusText(status))
			return "", false
		}
		resp, err = check(policy)
	}
	d := resp.GetDecision()
	if err != nil || d == nil || (!d.Allowed && d.Limit == 0) {
		s.writeJSONError(w, http.StatusServiceUnavailable, "fan-out admission unavailable")
		return "", false
	}
	if d.Limit > 0 {
		w.Header().Set("RateLimit-Limit", strconv.FormatUint(d.Limit, 10))
		w.Header().Set("RateLimit-Remaining", strconv.FormatUint(d.Remaining, 10))
		w.Header().Set("RateLimit-Reset", strconv.FormatUint(d.ResetAfterSecs, 10))
	}
	if !d.Allowed {
		retry := max(d.RetryAfterSecs, 1)
		w.Header().Set("Retry-After", strconv.FormatUint(retry, 10))
		s.writeJSONError(w, http.StatusTooManyRequests, fmt.Sprintf("Rate limit exceeded, retry after %ds", retry))
		return "", false
	}
	token := s.signFanoutToken(teamID, r.Method, r.URL.Path, time.Now())
	if token == "" {
		s.writeJSONError(w, http.StatusServiceUnavailable, "fan-out signing unavailable")
		return "", false
	}
	return token, true
}

func (s *Server) fetchFanoutPolicy(ctx context.Context, r *http.Request, teamID int64, refreshID string) (*schedulerv1.FanoutPolicy, int) {
	// A stalled node must not hold the caller beyond the scheduler's refresh lease.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var reply struct {
		TeamID     string          `json:"teamID"`
		Rate       json.RawMessage `json:"apiTeamRpsList"`
		ValidForMs uint64          `json:"validForMs"`
	}
	status, err := s.queryNodeAuth(ctx, nodeFanoutPolicyPath, controlPlaneKey(r), r.Header.Values(headerTeamID), &reply)
	if err != nil {
		s.logger.Warn("fetch fan-out policy failed", zap.Error(err))
		return nil, http.StatusServiceUnavailable
	}
	if status != http.StatusOK {
		return nil, status
	}
	// A missing field (e.g. during a rolling upgrade) must never be treated as
	// an explicit null. A stale identity must not populate another team's cache.
	if reply.TeamID != strconv.FormatInt(teamID, 10) || reply.ValidForMs == 0 || len(reply.Rate) == 0 {
		return nil, http.StatusServiceUnavailable
	}
	policy := &schedulerv1.FanoutPolicy{RefreshId: refreshID, ValidForMs: reply.ValidForMs}
	if string(reply.Rate) != "null" {
		var rate uint64
		if err := json.Unmarshal(reply.Rate, &rate); err != nil || rate == 0 {
			return nil, http.StatusServiceUnavailable
		}
		policy.RatePerSec = &rate
	}
	return policy, 0
}

func (s *Server) signFanoutToken(teamID int64, method, path string, now time.Time) string {
	if len(s.apiKey) == 0 {
		return ""
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return ""
	}
	return fanoutReceipt(s.apiKey, teamID, method, path, hex.EncodeToString(nonce[:]), now)
}

func fanoutReceipt(key []byte, teamID int64, method, path, nonce string, now time.Time) string {
	issued, expires := now.Unix(), now.Add(fanoutTokenTTL).Unix()
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s\n%d\n%s\n%s\n%s\n%d\n%d", fanoutDomainTag, teamID, method, path, nonce, issued, expires)
	return fmt.Sprintf("v2.%d.%s.%d.%d.%x", teamID, nonce, issued, expires, mac.Sum(nil))
}

func extractRateLimitHeaders(src http.Header) http.Header {
	if len(src) == 0 {
		return nil
	}
	var out http.Header
	for _, name := range rateLimitResponseHeaders {
		if val := strings.TrimSpace(src.Get(name)); val != "" {
			if out == nil {
				out = make(http.Header, len(rateLimitResponseHeaders))
			}
			out.Set(name, val)
		}
	}
	return out
}

func copyRateLimitHeaders(dst, src http.Header) {
	if len(src) == 0 {
		return
	}
	for _, name := range rateLimitResponseHeaders {
		if val := strings.TrimSpace(src.Get(name)); val != "" {
			dst.Set(name, val)
		}
	}
}

type upstreamStatusError struct {
	statusCode  int
	message     string
	contentType string
	body        []byte
	headers     http.Header
}

func (e *upstreamStatusError) Error() string {
	return e.message
}

func readUpstreamStatusError(resp *http.Response) *upstreamStatusError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	msg := http.StatusText(resp.StatusCode)
	if msg == "" {
		msg = "upstream error"
	}
	return &upstreamStatusError{
		statusCode:  resp.StatusCode,
		message:     msg,
		contentType: strings.TrimSpace(resp.Header.Get("Content-Type")),
		body:        body,
		headers:     extractRateLimitHeaders(resp.Header),
	}
}

func writeUpstreamStatusError(w http.ResponseWriter, statusErr *upstreamStatusError) {
	copyRateLimitHeaders(w.Header(), statusErr.headers)
	if len(statusErr.body) > 0 && strings.HasPrefix(strings.ToLower(statusErr.contentType), "application/json") {
		w.Header().Set("Content-Type", statusErr.contentType)
		w.WriteHeader(statusErr.statusCode)
		_, _ = w.Write(statusErr.body)
		return
	}
	http.Error(w, statusErr.message, statusErr.statusCode)
}
