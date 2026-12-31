package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// nodeAuthPath is the runtime node route that reports who a credential
	// authenticates as. Nodes own authentication; the gateway only asks.
	nodeAuthPath = "/internal/auth"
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
	admin bool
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

func (s *Server) selectAuthNode(ctx context.Context) (*schedulerv1.Node, error) {
	rpcStart := time.Now()
	resp, err := s.scheduler.GetAuthNode(ctx, &schedulerv1.GetAuthNodeRequest{})
	recordGatewaySchedulerRPC("GetAuthNode", rpcStart, err)
	if status.Code(err) != codes.Unimplemented {
		return resp.GetNode(), err
	}

	// Older schedulers only support active nodes for credential checks.
	rpcStart = time.Now()
	legacy, err := s.scheduler.Schedule(ctx, &schedulerv1.ScheduleRequest{SandboxAgnostic: true})
	recordGatewaySchedulerRPC("Schedule", rpcStart, err)
	return legacy.GetNode(), err
}

// lookupTeamKey asks a runtime node who raw authenticates as.
func (s *Server) lookupTeamKey(ctx context.Context, raw string) (teamKey, error) {
	node, err := s.selectAuthNode(ctx)
	if err != nil {
		return teamKey{}, fmt.Errorf("select a node: %w", err)
	}
	target, err := joinUpstream(node.GetEndpoint(), nodeAuthPath, nodeAuthPath, "")
	if err != nil {
		return teamKey{}, fmt.Errorf("build node auth URL: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return teamKey{}, fmt.Errorf("build node auth request: %w", err)
	}
	req.Header.Set(headerAPIKey, raw)
	req.Header.Set("Accept", "application/json")

	client := *s.httpClient
	// A redirect would forward the key to another origin.
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return teamKey{}, fmt.Errorf("request node auth: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return teamKey{status: resp.StatusCode}, nil
	case http.StatusOK:
		var identity struct {
			TeamID string `json:"teamID"`
			Admin  bool   `json:"admin"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&identity); err != nil {
			return teamKey{}, fmt.Errorf("decode node auth response: %w", err)
		}
		if identity.TeamID == "" {
			return teamKey{}, errors.New("node auth response names no team")
		}
		return teamKey{status: http.StatusOK, admin: identity.Admin}, nil
	default:
		return teamKey{}, fmt.Errorf("node auth returned status %d", resp.StatusCode)
	}
}
