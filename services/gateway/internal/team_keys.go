package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"
)

const (
	// nodeAuthPath is the runtime node route that reports who a credential
	// authenticates as. Nodes own authentication; the gateway only asks.
	nodeAuthPath         = "/internal/auth"
	nodeFanoutPolicyPath = "/internal/auth/fanout-policy"
	// Matches the seeded admin team (agentenv_domain::DEFAULT_TEAM_ID).
	defaultTeamID = 1
	// Nodes cache key lookups for up to a minute themselves, so a short
	// lifetime here adds little to how long a revoked key keeps working.
	teamKeyTTL = 10 * time.Second
	// Bounds memory when clients present many unknown keys.
	teamKeyCacheMaxEntries = 10_000
)

// teamKey is a runtime node's answer for a team API key.
type teamKey struct {
	// status is 200 for a valid key, 401 for an unknown key, and 403 for a
	// key of a banned team.
	status int
	// admin marks a key of an admin team, which has the admin key's rights.
	admin  bool
	teamID int64
}

type cachedTeamKey struct {
	key     teamKey
	fetched time.Time
}

// teamKeyCache keeps node answers by the SHA-256 of the key.
type teamKeyCache struct {
	now     func() time.Time
	mu      sync.Mutex
	entries map[[sha256.Size]byte]cachedTeamKey
}

func newTeamKeyCache() *teamKeyCache {
	return &teamKeyCache{
		now:     time.Now,
		entries: make(map[[sha256.Size]byte]cachedTeamKey),
	}
}

// resolve returns the cached answer for raw, or the answer of lookup, which
// it caches. A failed lookup is not cached.
func (c *teamKeyCache) resolve(raw string, lookup func() (teamKey, error)) (teamKey, error) {
	hash := sha256.Sum256([]byte(raw))
	now := c.now()
	c.mu.Lock()
	entry, ok := c.entries[hash]
	c.mu.Unlock()
	if ok && now.Sub(entry.fetched) < teamKeyTTL {
		return entry.key, nil
	}
	key, err := lookup()
	if err != nil {
		return teamKey{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= teamKeyCacheMaxEntries {
		// Entries live only for teamKeyTTL, so dropping all of them costs
		// each active key one more lookup.
		clear(c.entries)
	}
	c.entries[hash] = cachedTeamKey{key: key, fetched: now}
	return key, nil
}

// queryNodeAuth forwards only credentials and the optional effective team.
// Runtime nodes own both authentication and the metadata catalog.
func (s *Server) queryNodeAuth(ctx context.Context, path, raw string, asTeam []string, out any) (int, error) {
	rpcStart := time.Now()
	scheduled, err := s.scheduler.Schedule(ctx, &schedulerv1.ScheduleRequest{SandboxAgnostic: true})
	recordGatewaySchedulerRPC("Schedule", rpcStart, err)
	if err != nil {
		return 0, fmt.Errorf("select a node: %w", err)
	}
	target, err := joinUpstream(scheduled.GetNode().GetEndpoint(), path, path, "")
	if err != nil {
		return 0, fmt.Errorf("build node auth URL: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, fmt.Errorf("build node auth request: %w", err)
	}
	req.Header.Set(headerAPIKey, raw)
	for _, value := range asTeam {
		req.Header.Add(headerTeamID, value)
	}
	req.Header.Set("Accept", "application/json")

	client := *s.httpClient
	// A redirect would forward the key to another origin.
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("request node auth: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return resp.StatusCode, nil
	case http.StatusOK:
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(out); err != nil {
			return 0, fmt.Errorf("decode node auth response: %w", err)
		}
		return http.StatusOK, nil
	default:
		return 0, fmt.Errorf("node auth returned status %d", resp.StatusCode)
	}
}

func (s *Server) lookupTeamKey(ctx context.Context, raw string, asTeam []string) (teamKey, error) {
	var identity struct {
		TeamID string `json:"teamID"`
		Admin  bool   `json:"admin"`
	}
	status, err := s.queryNodeAuth(ctx, nodeAuthPath, raw, asTeam, &identity)
	if err != nil || status != http.StatusOK {
		return teamKey{status: status}, err
	}
	id, err := strconv.ParseInt(identity.TeamID, 10, 64)
	if err != nil || id <= 0 {
		return teamKey{}, errors.New("node auth response names no valid team")
	}
	return teamKey{status: status, admin: identity.Admin, teamID: id}, nil
}
