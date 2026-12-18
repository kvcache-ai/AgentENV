package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// Revoked keys and banned teams stop working within this interval.
	teamKeyPositiveTTL = 60 * time.Second
	teamKeyNegativeTTL = 10 * time.Second
	// Bounds memory when clients present many unknown keys.
	teamKeyCacheMaxEntries = 10_000
)

// TeamIdentity is the team a presented API key authenticates as.
type TeamIdentity struct {
	KeyID  string
	TeamID int64
	Banned bool
	// Admin marks a key of an admin team, which has the admin key's rights.
	Admin bool
}

// TeamKeyLookup resolves a stored API key hash to the team it belongs to.
// It returns nil for an unknown key.
type TeamKeyLookup interface {
	LookupTeamKey(ctx context.Context, hash string) (*TeamIdentity, error)
}

// HashAPIKey returns the stored form of a raw API key, E2B's
// "$sha256$<base64>". It matches agentenv_domain::ApiKeyHash.
func HashAPIKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return "$sha256$" + base64.RawStdEncoding.EncodeToString(sum[:])
}

type cachedTeamKey struct {
	identity *TeamIdentity
	fetched  time.Time
}

func (c cachedTeamKey) fresh(now time.Time) bool {
	ttl := teamKeyNegativeTTL
	if c.identity != nil {
		ttl = teamKeyPositiveTTL
	}
	return now.Sub(c.fetched) < ttl
}

type teamKeyCache struct {
	lookup  TeamKeyLookup
	now     func() time.Time
	mu      sync.Mutex
	entries map[string]cachedTeamKey
}

func newTeamKeyCache(lookup TeamKeyLookup) *teamKeyCache {
	return &teamKeyCache{
		lookup:  lookup,
		now:     time.Now,
		entries: make(map[string]cachedTeamKey),
	}
}

func (c *teamKeyCache) resolve(ctx context.Context, raw string) (*TeamIdentity, error) {
	hash := HashAPIKey(raw)
	now := c.now()
	c.mu.Lock()
	entry, ok := c.entries[hash]
	c.mu.Unlock()
	if ok && entry.fresh(now) {
		return entry.identity, nil
	}
	identity, err := c.lookup.LookupTeamKey(ctx, hash)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= teamKeyCacheMaxEntries {
		for key, cached := range c.entries {
			if !cached.fresh(now) {
				delete(c.entries, key)
			}
		}
		if len(c.entries) >= teamKeyCacheMaxEntries {
			c.entries = make(map[string]cachedTeamKey)
		}
	}
	c.entries[hash] = cachedTeamKey{identity: identity, fetched: now}
	return identity, nil
}

// NewTeamKeyLookup returns the team key lookup for a metadata catalog URL:
// a read-only PostgreSQL query for postgres(ql)://, or the metadata service's
// RPC for http(s)://, authenticated with token. It returns nil without error
// for an empty or other URL, which leaves only the admin key valid.
func NewTeamKeyLookup(ctx context.Context, databaseURL, token string) (TeamKeyLookup, func(), error) {
	switch {
	case strings.HasPrefix(databaseURL, "postgres://"), strings.HasPrefix(databaseURL, "postgresql://"):
		pool, err := pgxpool.New(ctx, databaseURL)
		if err != nil {
			// The URL may contain credentials; do not echo it.
			return nil, nil, errors.New("open metadata database for team API keys")
		}
		return &postgresTeamKeyLookup{pool: pool}, pool.Close, nil
	case strings.HasPrefix(databaseURL, "http://"), strings.HasPrefix(databaseURL, "https://"):
		return &metadataTeamKeyLookup{
			client: &http.Client{
				Timeout: 10 * time.Second,
				// A redirect would forward the token to another origin.
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			},
			url:   strings.TrimRight(databaseURL, "/") + "/rpc/v1/resolve_api_key",
			token: token,
		}, func() {}, nil
	default:
		return nil, func() {}, nil
	}
}

type postgresTeamKeyLookup struct {
	pool *pgxpool.Pool
}

func (l *postgresTeamKeyLookup) LookupTeamKey(ctx context.Context, hash string) (*TeamIdentity, error) {
	var identity TeamIdentity
	err := l.pool.QueryRow(ctx,
		`SELECT k.key_id::text, k.team_id, t.is_banned, t.is_admin
		 FROM team_api_keys k JOIN teams t ON t.team_id = k.team_id
		 WHERE k.key_hash = $1`,
		hash,
	).Scan(&identity.KeyID, &identity.TeamID, &identity.Banned, &identity.Admin)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query team API key: %w", err)
	}
	return &identity, nil
}

type metadataTeamKeyLookup struct {
	client *http.Client
	url    string
	token  string
}

// metadataIdentity mirrors agentenv_domain::ApiKeyIdentity.
type metadataIdentity struct {
	KeyID string `json:"key_id"`
	Team  struct {
		ID int64 `json:"id"`
	} `json:"team"`
	TeamBanned bool `json:"team_banned"`
	TeamAdmin  bool `json:"team_admin"`
}

func (l *metadataTeamKeyLookup) LookupTeamKey(ctx context.Context, hash string) (*TeamIdentity, error) {
	body, err := json.Marshal([]string{hash})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerAPIKey, l.token)
	resp, err := l.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call metadata service: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metadata service returned HTTP %d", resp.StatusCode)
	}
	// The RPC returns a serialized Rust Result: {"Ok": identity-or-null} or {"Err": ...}.
	var result struct {
		Ok  *metadataIdentity `json:"Ok"`
		Err json.RawMessage   `json:"Err"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode metadata response: %w", err)
	}
	if len(result.Err) > 0 {
		return nil, fmt.Errorf("metadata service error: %s", result.Err)
	}
	if result.Ok == nil {
		return nil, nil
	}
	return &TeamIdentity{
		KeyID:  result.Ok.KeyID,
		TeamID: result.Ok.Team.ID,
		Banned: result.Ok.TeamBanned,
		Admin:  result.Ok.TeamAdmin,
	}, nil
}
