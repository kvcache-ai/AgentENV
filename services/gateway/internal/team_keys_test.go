package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

type fakeTeamKeys struct {
	keys  map[string]*TeamIdentity
	calls int
}

func (f *fakeTeamKeys) LookupTeamKey(_ context.Context, hash string) (*TeamIdentity, error) {
	f.calls++
	return f.keys[hash], nil
}

func TestHashAPIKeyMatchesRustFormat(t *testing.T) {
	// Same vector as agentenv_domain::ApiKeyHash::of("abc").
	if got, want := HashAPIKey("abc"), "$sha256$ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0"; got != want {
		t.Fatalf("HashAPIKey = %q, want %q", got, want)
	}
}

func TestTeamKeyCacheHonorsTTLs(t *testing.T) {
	lookup := &fakeTeamKeys{keys: map[string]*TeamIdentity{
		HashAPIKey("team-key"): {KeyID: "k", TeamID: 2},
	}}
	cache := newTeamKeyCache(lookup)
	now := time.Unix(1_000, 0)
	cache.now = func() time.Time { return now }
	ctx := context.Background()

	for range 2 {
		if identity, _ := cache.resolve(ctx, "team-key"); identity == nil || identity.TeamID != 2 {
			t.Fatalf("resolve(team-key) = %v", identity)
		}
		if identity, _ := cache.resolve(ctx, "unknown"); identity != nil {
			t.Fatalf("resolve(unknown) = %v", identity)
		}
	}
	if lookup.calls != 2 {
		t.Fatalf("lookups = %d, want 2 cached", lookup.calls)
	}
	now = now.Add(teamKeyNegativeTTL)
	cache.resolve(ctx, "unknown")
	cache.resolve(ctx, "team-key")
	if lookup.calls != 3 {
		t.Fatalf("lookups = %d, want only the miss refreshed", lookup.calls)
	}
	now = now.Add(teamKeyPositiveTTL)
	cache.resolve(ctx, "team-key")
	if lookup.calls != 4 {
		t.Fatalf("lookups = %d, want the hit refreshed", lookup.calls)
	}
}

func TestControlPlaneStatusForTeamKeys(t *testing.T) {
	const adminKey = "e2b_0123456789abcdef0123456789abcdef01234567"
	lookup := &fakeTeamKeys{keys: map[string]*TeamIdentity{
		HashAPIKey("team-key"):   {KeyID: "k1", TeamID: 2},
		HashAPIKey("banned-key"): {KeyID: "k2", TeamID: 3, Banned: true},
		HashAPIKey("admins-key"): {KeyID: "k3", TeamID: 4, Admin: true},
	}}
	s, err := NewServer(zap.NewNop(), nil, ServerOptions{APIKey: adminKey, TeamKeys: lookup})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, header, value string
		want                int
	}{
		{"/sandboxes", headerAPIKey, adminKey, 0},
		{"/nodes", headerAdminToken, adminKey, 0},
		{"/sandboxes", headerAPIKey, "team-key", 0},
		{"/sandboxes", headerAPIKey, "unknown-key", http.StatusUnauthorized},
		{"/sandboxes", headerAPIKey, "banned-key", http.StatusForbidden},
		{"/nodes", headerAPIKey, "team-key", http.StatusForbidden},
		{"/admin/teams", headerAPIKey, "team-key", http.StatusForbidden},
		// Every spelling the gateway dispatches as a node route is an admin route.
		{"/nodes%20", headerAPIKey, "team-key", http.StatusForbidden},
		{"//nodes/node-a", headerAPIKey, "team-key", http.StatusForbidden},
		{"/nodes%20", headerAPIKey, "admins-key", 0},
		{"/nodes", headerAPIKey, "admins-key", 0},
		{"/admin/teams", headerAPIKey, "admins-key", 0},
		{"/nodes", headerAdminToken, "admins-key", http.StatusUnauthorized},
		{"/nodes", headerAdminToken, "team-key", http.StatusUnauthorized},
		{"/sandboxes", "", "", http.StatusUnauthorized},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.header != "" {
			r.Header.Set(tc.header, tc.value)
		}
		if got := s.controlPlaneStatus(r); got != tc.want {
			t.Errorf("%s %s=%s: status %d, want %d", tc.path, tc.header, tc.value, got, tc.want)
		}
	}

	withoutTeamKeys, err := NewServer(zap.NewNop(), nil, ServerOptions{APIKey: adminKey})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/sandboxes", nil)
	r.Header.Set(headerAPIKey, "team-key")
	if got := withoutTeamKeys.controlPlaneStatus(r); got != http.StatusUnauthorized {
		t.Errorf("without a lookup, team keys get %d, want 401", got)
	}
}

type blockingTeamKeys struct{}

func (blockingTeamKeys) LookupTeamKey(ctx context.Context, _ string) (*TeamIdentity, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestControlPlaneStatusBoundsTeamKeyLookup(t *testing.T) {
	s, err := NewServer(zap.NewNop(), nil, ServerOptions{
		APIKey:         "e2b_0123456789abcdef0123456789abcdef01234567",
		TeamKeys:       blockingTeamKeys{},
		RequestTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/sandboxes", nil)
	r.Header.Set(headerAPIKey, "team-key")
	if got := s.controlPlaneStatus(r); got != http.StatusServiceUnavailable {
		t.Errorf("stalled lookup: status %d, want 503", got)
	}
}

func TestMetadataTeamKeyLookupCallsResolveRPC(t *testing.T) {
	responses := map[string]string{
		HashAPIKey("team-key"):   `{"Ok":{"key_id":"k1","team":{"id":2,"slug":"alpha"},"team_banned":true,"team_admin":true}}`,
		HashAPIKey("unknown"):    `{"Ok":null}`,
		HashAPIKey("broken-key"): `{"Err":{"Backend":{"message":"down"}}}`,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/rpc/v1/resolve_api_key" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get(headerAPIKey); got != "admin-token" {
			t.Errorf("token header = %q", got)
		}
		var args []string
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil || len(args) != 1 {
			t.Fatalf("decode args %v: %v", args, err)
		}
		_, _ = w.Write([]byte(responses[args[0]]))
	}))
	defer server.Close()

	lookup, closeLookup, err := NewTeamKeyLookup(context.Background(), server.URL+"/", "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	defer closeLookup()
	ctx := context.Background()
	identity, err := lookup.LookupTeamKey(ctx, HashAPIKey("team-key"))
	if err != nil || identity == nil || *identity != (TeamIdentity{KeyID: "k1", TeamID: 2, Banned: true, Admin: true}) {
		t.Fatalf("team key = %+v, %v", identity, err)
	}
	if identity, err := lookup.LookupTeamKey(ctx, HashAPIKey("unknown")); identity != nil || err != nil {
		t.Fatalf("unknown key = %+v, %v", identity, err)
	}
	if _, err := lookup.LookupTeamKey(ctx, HashAPIKey("broken-key")); err == nil {
		t.Fatal("expected an error for an Err response")
	}
}

func TestNewTeamKeyLookupWithoutCatalogAcceptsOnlyAdmin(t *testing.T) {
	for _, url := range []string{"", "sqlite:///var/lib/aenv/metadata.sqlite3"} {
		lookup, closeLookup, err := NewTeamKeyLookup(context.Background(), url, "admin-token")
		if err != nil || lookup != nil {
			t.Fatalf("%q: lookup %v, err %v", url, lookup, err)
		}
		closeLookup()
	}
}

// TestPostgresTeamKeyLookupReadsTheMetadataSchema runs the lookup against the
// real metadata migrations. It needs AENV_TEST_DATABASE_URL to name a
// PostgreSQL server where the user may create databases.
func TestPostgresTeamKeyLookupReadsTheMetadataSchema(t *testing.T) {
	serverURL := os.Getenv("AENV_TEST_DATABASE_URL")
	if serverURL == "" {
		t.Skip("set AENV_TEST_DATABASE_URL to a PostgreSQL server to run")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	name := fmt.Sprintf("aenv_gateway_keys_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)") }()
	dbURL, err := url.Parse(serverURL)
	if err != nil {
		t.Fatal(err)
	}
	dbURL.Path = "/" + name

	db, err := pgx.Connect(ctx, dbURL.String())
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := filepath.Glob(filepath.Join("..", "..", "..", "crates", "metadata", "migrations", "postgres", "*.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("find migrations: %v, %v", migrations, err)
	}
	sort.Strings(migrations)
	for _, path := range migrations {
		sql, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}
	const keyID = "3f8e1c2a-0000-4000-8000-000000000002"
	var teamID int64
	if err := db.QueryRow(ctx,
		`INSERT INTO teams (slug, name, is_banned, blocked_reason, created_at, updated_at)
		 VALUES ('alpha', 'Alpha', TRUE, 'billing', 0, 0) RETURNING team_id`).Scan(&teamID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx,
		`INSERT INTO team_api_keys (key_id, team_id, key_hash, name, mask_prefix, mask_suffix, value_length, created_at)
		 VALUES ($1, $2, $3, 'ci', 'ab', 'cdef', 40, 0)`, keyID, teamID, HashAPIKey("team-key")); err != nil {
		t.Fatal(err)
	}
	db.Close(ctx)

	lookup, closeLookup, err := NewTeamKeyLookup(ctx, dbURL.String(), "unused")
	if err != nil || lookup == nil {
		t.Fatalf("lookup %v, err %v", lookup, err)
	}
	defer closeLookup()
	identity, err := lookup.LookupTeamKey(ctx, HashAPIKey("team-key"))
	if err != nil || identity == nil || *identity != (TeamIdentity{KeyID: keyID, TeamID: teamID, Banned: true}) {
		t.Fatalf("team key = %+v, %v", identity, err)
	}
	if identity, err := lookup.LookupTeamKey(ctx, HashAPIKey("unknown")); identity != nil || err != nil {
		t.Fatalf("unknown key = %+v, %v", identity, err)
	}
}
