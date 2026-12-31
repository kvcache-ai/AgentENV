package gateway

import (
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestMatchPathRoute(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		owner  routeOwner
		id     string
	}{
		{name: "sandbox detail", method: http.MethodGet, path: "/sandboxes/sbx-123", owner: ownerSandbox, id: "sbx-123"},
		{name: "sandbox detail with trailing slash", method: http.MethodGet, path: "/sandboxes/sbx-123/"},
		{name: "sandbox delete", method: http.MethodDelete, path: "/sandboxes/sbx-123", owner: ownerSandbox, id: "sbx-123"},
		{name: "v2 sandbox logs", method: http.MethodGet, path: "/v2/sandboxes/sbx-123/logs", owner: ownerSandbox, id: "sbx-123"},
		{name: "v2 logs wrong method", method: http.MethodPost, path: "/v2/sandboxes/sbx-123/logs"},
		{name: "v2 logs missing ID", method: http.MethodGet, path: "/v2/sandboxes//logs"},
		{name: "v2 sandbox connect", method: http.MethodPost, path: "/v2/sandboxes/sbx-123/connect", owner: ownerSandbox, id: "sbx-123"},
		{name: "v2 connect wrong method", method: http.MethodGet, path: "/v2/sandboxes/sbx-123/connect"},
		{name: "sandbox pause", method: http.MethodPost, path: "/sandboxes/sbx-123/pause", owner: ownerSandbox, id: "sbx-123"},
		{name: "sandbox pause blank ID", method: http.MethodPost, path: "/sandboxes/ /pause"},
		{name: "sandbox pause empty segment", method: http.MethodPost, path: "/sandboxes//pause"},
		{name: "sandbox fork", method: http.MethodPost, path: "/sandboxes/sbx-123/fork", owner: ownerSandboxFork, id: "sbx-123"},
		{name: "sandbox network update", method: http.MethodPut, path: "/sandboxes/sbx-123/network", owner: ownerSandbox, id: "sbx-123"},
		{name: "network update wrong method", method: http.MethodPost, path: "/sandboxes/sbx-123/network"},
		{name: "sandbox paused retention update", method: http.MethodPut, path: "/sandboxes/sbx-123/paused-retention", owner: ownerSandbox, id: "sbx-123"},
		{name: "custom extension params get", method: http.MethodGet, path: "/sandboxes/sbx-123/custom-extension-params", owner: ownerSandbox, id: "sbx-123"},
		{name: "custom extension params patch", method: http.MethodPatch, path: "/sandboxes/sbx-123/custom-extension-params", owner: ownerSandbox, id: "sbx-123"},
		{name: "custom extension params post", method: http.MethodPost, path: "/sandboxes/sbx-123/custom-extension-params"},
		{name: "data-plane shaped path", method: http.MethodGet, path: "/sandboxes/sbx-123/files"},
		{name: "sandbox list", method: http.MethodGet, path: "/sandboxes"},
		{name: "cold sandbox create", method: http.MethodPost, path: "/sandboxes-cold"},
		{name: "v2 build allocation", method: http.MethodPost, path: "/v2/templates/tmpl/builds/build-1", owner: ownerNewBuild, id: "build-1"},
		{name: "v2 build wrong method", method: http.MethodGet, path: "/v2/templates/tmpl/builds/build-1"},
		{name: "builder allocation", method: http.MethodPut, path: "/templates/tmpl/builds/build-1/builder", owner: ownerNewBuildConfirmed, id: "build-1"},
		{name: "builder release", method: http.MethodDelete, path: "/templates/tmpl/builds/build-1/builder", owner: ownerBuild, id: "build-1"},
		{name: "build status read", method: http.MethodGet, path: "/templates/tmpl/builds/build-1/status", owner: ownerBuildRead, id: "build-1"},
		{name: "build logs read", method: http.MethodGet, path: "/templates/tmpl/builds/build-1/logs", owner: ownerBuildRead, id: "build-1"},
		{name: "build status other method", method: http.MethodPost, path: "/templates/tmpl/builds/build-1/status", owner: ownerBuild, id: "build-1"},
		{name: "build missing template", method: http.MethodGet, path: "/templates//builds/build-1/status"},
		{name: "unknown build child", method: http.MethodGet, path: "/templates/tmpl/builds/build-1/other"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			route, ok := matchPathRoute(tc.method, tc.path)
			if wantOK := tc.owner != 0; ok != wantOK || route.owner != tc.owner || route.id != tc.id {
				t.Fatalf("matchPathRoute(%s %s) = (%+v, %v), want owner %v id %q", tc.method, tc.path, route, ok, tc.owner, tc.id)
			}
		})
	}
}

// Every API operation addressed by a sandbox or build ID must be routed by
// its path, and every path route must name an API operation.
func TestPathRoutesCoverOpenAPI(t *testing.T) {
	raw, err := os.ReadFile("../../../src/api/openapi.yml")
	if err != nil {
		t.Fatalf("read OpenAPI spec: %v", err)
	}
	var spec struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse OpenAPI spec: %v", err)
	}

	used := make([]bool, len(pathRoutes))
	for path, operations := range spec.Paths {
		for method := range operations {
			method = strings.ToUpper(method)
			switch method {
			case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
			default:
				continue
			}
			if isSandboxMetricsListRequest(httptest.NewRequest(method, path, nil)) {
				// Answered by the gateway before path routing.
				continue
			}
			ownedByID := strings.Contains(path, "{sandboxID}") || strings.Contains(path, "{buildID}")
			if _, ok := matchPathRoute(method, path); ok != ownedByID {
				t.Errorf("%s %s: path routed = %v, want %v; update pathRoutes", method, path, ok, ownedByID)
			}
			for i, candidate := range pathRoutes {
				if candidate.method != "" && candidate.method != method {
					continue
				}
				if _, matched := matchPathPattern(candidate.pattern, strings.Split(path, "/")); matched {
					used[i] = true
				}
			}
		}
	}
	for i, route := range pathRoutes {
		if !used[i] {
			t.Errorf("pathRoutes entry %q %s matches no OpenAPI operation", route.method, route.pattern)
		}
	}
}

func TestMatchCatalogRequest(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		want   bool
	}{
		{name: "list v2 templates", method: http.MethodGet, path: "/v2/templates", want: true},
		{name: "list v2 templates trailing slash", method: http.MethodGet, path: "/v2/templates/", want: false},
		{name: "list templates", method: http.MethodGet, path: "/templates", want: true},
		{name: "list template builds", method: http.MethodGet, path: "/templates/tmpl-1", want: true},
		{name: "update template", method: http.MethodPatch, path: "/templates/tmpl-1", want: true},
		{name: "template delete is snapshot-routed", method: http.MethodDelete, path: "/templates/tmpl-1", want: false},
		{name: "get template alias", method: http.MethodGet, path: "/templates/aliases/tmpl-1", want: true},
		{name: "create template build job", method: http.MethodPost, path: "/v3/templates", want: true},
		{name: "allocate template build", method: http.MethodPost, path: "/v2/templates/tmpl-1/builds/build-1", want: false},
		{name: "allocate builder", method: http.MethodPut, path: "/templates/tmpl-1/builds/build-1/builder", want: false},
		{name: "read build status", method: http.MethodGet, path: "/templates/tmpl-1/builds/build-1/status", want: false},
		{name: "list volumes", method: http.MethodGet, path: "/volumes", want: true},
		{name: "create volume", method: http.MethodPost, path: "/volumes", want: true},
		{name: "get volume", method: http.MethodGet, path: "/volumes/vol_123", want: true},
		{name: "delete volume", method: http.MethodDelete, path: "/volumes/vol_123", want: true},
		{name: "unknown volume child", method: http.MethodGet, path: "/volumes/vol_123/extra", want: false},
		{name: "publish image", method: http.MethodPost, path: "/images", want: true},
		{name: "images wrong method", method: http.MethodGet, path: "/images", want: false},
		{name: "create own team key", method: http.MethodPost, path: "/api-keys", want: true},
		{name: "api keys wrong method", method: http.MethodGet, path: "/api-keys", want: false},
		{name: "create team", method: http.MethodPost, path: "/unstable/admin/teams", want: true},
		{name: "list teams", method: http.MethodGet, path: "/unstable/admin/teams?limit=10", want: true},
		{name: "inspect team", method: http.MethodGet, path: "/unstable/admin/teams/2", want: true},
		{name: "update team", method: http.MethodPatch, path: "/unstable/admin/teams/2", want: true},
		{name: "read team limits", method: http.MethodGet, path: "/unstable/admin/teams/2/limits", want: true},
		{name: "update team limits", method: http.MethodPatch, path: "/unstable/admin/teams/2/limits", want: true},
		{name: "replace team limits", method: http.MethodPut, path: "/unstable/admin/teams/2/limits", want: false},
		{name: "issue team key", method: http.MethodPost, path: "/admin/teams/2/api-keys", want: true},
		{name: "other admin path", method: http.MethodGet, path: "/admin/other", want: false},
		{name: "create sandbox needs placement", method: http.MethodPost, path: "/sandboxes", want: false},
		{name: "unknown path", method: http.MethodGet, path: "/unknown", want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if got := isCatalogRequest(req); got != tc.want {
				t.Fatalf("isCatalogRequest(%s %s) = %v, want %v", tc.method, tc.path, got, tc.want)
			}
		})
	}
}

// Every API operation must be handled by exactly one gateway route category:
// a path route, a snapshot route, a gateway handler, a sandbox placement
// request, or a shared-catalog request. Catalog operations must not fall
// through to the resource-filtered placement schedule.
func TestCatalogRoutesCoverOpenAPI(t *testing.T) {
	raw, err := os.ReadFile("../../../src/api/openapi.yml")
	if err != nil {
		t.Fatalf("read OpenAPI spec: %v", err)
	}
	var spec struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse OpenAPI spec: %v", err)
	}

	placeholder := regexp.MustCompile(`\{[^}]+\}`)
	used := make([]bool, len(catalogRoutes))
	for path, operations := range spec.Paths {
		concrete := placeholder.ReplaceAllString(path, "x")
		for method := range operations {
			method = strings.ToUpper(method)
			switch method {
			case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
			default:
				continue
			}
			req := httptest.NewRequest(method, concrete, nil)
			// Gateway handlers run before path matching, and
			// GET /sandboxes/metrics also matches /sandboxes/{id}.
			_, nodeDetail := isNodeDetailRequest(req)
			special := concrete == "/health" ||
				isClusterListRequest(req) ||
				isSandboxMetricsListRequest(req) ||
				isNodeListRequest(req) ||
				nodeDetail
			catalog := isCatalogRequest(req)
			if special && catalog {
				t.Errorf("%s %s: classified as both a gateway special route and a catalog route", method, path)
			}
			categories := 0
			if special {
				categories++
			} else {
				if _, ok := matchPathRoute(method, concrete); ok {
					categories++
				}
				if operation, _ := snapshotRequestOperation(req); operation != snapshotOperationNone {
					categories++
				}
				if method == http.MethodPost && (concrete == "/sandboxes" || concrete == "/sandboxes-cold" || concrete == "/v2/sandboxes") {
					categories++
				}
				if catalog {
					categories++
				}
			}
			if catalog {
				parts := strings.Split(concrete, "/")
				for i, route := range catalogRoutes {
					if route.method != method {
						continue
					}
					if _, matched := matchPathPattern(route.pattern, parts); matched {
						used[i] = true
					}
				}
			}
			if categories != 1 {
				t.Errorf("%s %s: classified by %d gateway route categories, want exactly 1", method, path, categories)
			}
		}
	}
	for i, route := range catalogRoutes {
		if !used[i] {
			t.Errorf("catalogRoutes entry %q %s matches no OpenAPI operation", route.method, route.pattern)
		}
	}
}

func TestControlPlaneMuxCoversOpenAPI(t *testing.T) {
	raw, err := os.ReadFile("../../../src/api/openapi.yml")
	if err != nil {
		t.Fatalf("read OpenAPI spec: %v", err)
	}
	var spec struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse OpenAPI spec: %v", err)
	}

	server := newTestServer(t, stubSchedulerClient{}, 1, 1024)
	placeholder := regexp.MustCompile(`\{[^}]+\}`)

	for path, operations := range spec.Paths {
		concrete := placeholder.ReplaceAllString(path, "id-1")
		blankSegment := placeholder.ReplaceAllString(path, "%20")
		for method := range operations {
			method = strings.ToUpper(method)
			switch method {
			case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
			default:
				continue
			}
			if concrete == "/health" {
				continue
			}

			req := httptest.NewRequest(method, concrete, nil)
			if _, ok := server.matchExplicitControlPlaneRoute(req); !ok {
				t.Errorf("%s %s (concrete %s) did not match controlPlaneMux", method, path, concrete)
			}

			// Trailing slashes and uncleaned // segments must never match or trigger ServeMux 307 redirects.
			if _, ok := server.matchExplicitControlPlaneRoute(httptest.NewRequest(method, concrete+"/", nil)); ok {
				t.Errorf("%s %s/ unexpectedly matched controlPlaneMux", method, concrete)
			}
			if _, ok := server.matchExplicitControlPlaneRoute(httptest.NewRequest(method, "/"+concrete, nil)); ok {
				t.Errorf("%s /%s unexpectedly matched controlPlaneMux", method, concrete)
			}
			if blankSegment != concrete {
				if _, ok := server.matchExplicitControlPlaneRoute(httptest.NewRequest(method, blankSegment, nil)); ok {
					t.Errorf("%s %s with blank wildcard unexpectedly matched controlPlaneMux", method, blankSegment)
				}
			}
			if method == http.MethodGet && operations["head"] == nil {
				if _, ok := server.matchExplicitControlPlaneRoute(httptest.NewRequest(http.MethodHead, concrete, nil)); ok {
					t.Errorf("HEAD %s unexpectedly matched GET-only control-plane route", concrete)
				}
			}
		}
	}

	// Encoded slashes (%2F) are valid in snapshot references, not in sandbox/node/volume IDs.
	for _, tc := range []struct {
		method string
		target string
		want   bool
	}{
		{http.MethodGet, "/snapshots/ns%2Fsnap-1", true},
		{http.MethodDelete, "/snapshots/ns%2Fsnap-1", true},
		{http.MethodDelete, "/templates/ns%2Ftmpl-1", true},
		{http.MethodPost, "/snapshots/ns%2Fsnap-1/promote", true},
		{http.MethodGet, "/sandboxes/ns%2Fsbx-1", false},
		{http.MethodGet, "/nodes/ns%2Fnode-1", false},
		{http.MethodGet, "/volumes/ns%2Fvol-1", false},
	} {
		req := httptest.NewRequest(tc.method, tc.target, nil)
		if _, got := server.matchExplicitControlPlaneRoute(req); got != tc.want {
			t.Errorf("matchExplicitControlPlaneRoute(%s %s) = %v, want %v", tc.method, tc.target, got, tc.want)
		}
	}
}
