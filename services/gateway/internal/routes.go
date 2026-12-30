package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// routeOwner says how the gateway picks the node for a request whose path
// names the sandbox or build that owns it.
type routeOwner int

const (
	// ownerSandbox routes to the node that owns the {id} sandbox.
	ownerSandbox routeOwner = iota + 1
	// ownerSandboxFork routes to the source sandbox's node and records the
	// forked children from the response.
	ownerSandboxFork
	// ownerBuild routes to the node that runs the {id} template build.
	ownerBuild
	// ownerBuildRead routes like ownerBuild, but a build without a binding is
	// finished and is read from the shared metadata catalog instead.
	ownerBuildRead
	// ownerNewBuild schedules a builder and binds the {id} build to it.
	ownerNewBuild
	// ownerNewBuildConfirmed schedules a builder and binds the build ID the
	// upstream returns in x-agentenv-build-id, which must equal {id}.
	ownerNewBuildConfirmed
)

type pathRoute struct {
	method  string // empty matches any method
	pattern string // "{id}" captures the owner ID; other "{...}" segments match any value
	owner   routeOwner
}

// pathRoutes lists every API route whose owning node follows from its path.
// The first match wins. TestPathRoutesCoverOpenAPI keeps it in step with
// src/api/openapi.yml.
var pathRoutes = []pathRoute{
	{http.MethodGet, "/sandboxes/{id}", ownerSandbox},
	{http.MethodDelete, "/sandboxes/{id}", ownerSandbox},
	{http.MethodGet, "/sandboxes/{id}/metrics", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/pause", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/resume", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/fork", ownerSandboxFork},
	{http.MethodPost, "/sandboxes/{id}/connect", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/timeout", ownerSandbox},
	{http.MethodPut, "/sandboxes/{id}/paused-retention", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/refreshes", ownerSandbox},
	{http.MethodPost, "/sandboxes/{id}/snapshots", ownerSandbox},
	{http.MethodPut, "/sandboxes/{id}/network", ownerSandbox},
	{http.MethodGet, "/sandboxes/{id}/custom-extension-params", ownerSandbox},
	{http.MethodPatch, "/sandboxes/{id}/custom-extension-params", ownerSandbox},
	{http.MethodGet, "/v2/sandboxes/{id}/logs", ownerSandbox},
	{http.MethodPost, "/v2/sandboxes/{id}/connect", ownerSandbox},

	{http.MethodPost, "/v2/templates/{templateID}/builds/{id}", ownerNewBuild},
	{http.MethodPut, "/templates/{templateID}/builds/{id}/builder", ownerNewBuildConfirmed},
	{http.MethodGet, "/templates/{templateID}/builds/{id}/status", ownerBuildRead},
	{http.MethodGet, "/templates/{templateID}/builds/{id}/logs", ownerBuildRead},
	{"", "/templates/{templateID}/builds/{id}/builder", ownerBuild},
	{"", "/templates/{templateID}/builds/{id}/status", ownerBuild},
	{"", "/templates/{templateID}/builds/{id}/logs", ownerBuild},
}

// catalogRoute matches a control-plane API whose owning node does not matter
// because its state lives in the shared metadata catalog or shared repository.
type catalogRoute struct {
	method  string
	pattern string
}

// catalogRoutes lists every API that any active node can serve. Gateway
// schedules these requests sandbox-agnostically so node_resource_limit filters
// for sandbox placement cannot reject catalog reads or writes while every node
// is at capacity. TestCatalogRoutesCoverOpenAPI keeps this list in step with
// src/api/openapi.yml.
var catalogRoutes = []catalogRoute{
	{http.MethodPost, "/v3/templates"},
	{http.MethodGet, "/v2/templates"},
	{http.MethodGet, "/templates"},
	{http.MethodGet, "/templates/aliases/{alias}"},
	{http.MethodGet, "/templates/{templateID}"},
	{http.MethodPatch, "/templates/{templateID}"},
	{http.MethodGet, "/volumes"},
	{http.MethodPost, "/volumes"},
	{http.MethodGet, "/volumes/{volumeID}"},
	{http.MethodDelete, "/volumes/{volumeID}"},
	{http.MethodPost, "/images"},
	{http.MethodPost, "/api-keys"},
	{http.MethodGet, "/admin/teams/{teamID}/api-keys"},
	{http.MethodPost, "/admin/teams/{teamID}/api-keys"},
	{http.MethodDelete, "/admin/teams/{teamID}/api-keys/{apiKeyID}"},
	{http.MethodPost, "/unstable/admin/teams"},
	{http.MethodGet, "/unstable/admin/teams"},
	{http.MethodGet, "/unstable/admin/teams/{teamID}"},
	{http.MethodPatch, "/unstable/admin/teams/{teamID}"},
	{http.MethodGet, "/unstable/admin/teams/{teamID}/limits"},
	{http.MethodPatch, "/unstable/admin/teams/{teamID}/limits"},
	{http.MethodPut, "/unstable/admin/teams/{teamID}/admin"},
	{http.MethodDelete, "/unstable/admin/teams/{teamID}/admin"},
}

func isCatalogRequest(r *http.Request) bool {
	parts := strings.Split(r.URL.Path, "/")
	for _, route := range catalogRoutes {
		if route.method != r.Method {
			continue
		}
		if _, ok := matchPathPattern(route.pattern, parts); ok {
			return true
		}
	}
	return false
}

type pathRouteMatch struct {
	owner routeOwner
	id    string
}

func (m pathRouteMatch) allocatesBuild() bool {
	return m.owner == ownerNewBuild || m.owner == ownerNewBuildConfirmed
}

// matchPathRoute returns the first route in pathRoutes that matches the
// request, with the owner ID taken from its path.
func matchPathRoute(method, path string) (pathRouteMatch, bool) {
	parts := strings.Split(path, "/")
	for _, route := range pathRoutes {
		if route.method != "" && route.method != method {
			continue
		}
		if id, ok := matchPathPattern(route.pattern, parts); ok {
			return pathRouteMatch{owner: route.owner, id: id}, true
		}
	}
	return pathRouteMatch{}, false
}

func matchPathPattern(pattern string, parts []string) (string, bool) {
	segments := strings.Split(pattern, "/")
	if len(segments) != len(parts) {
		return "", false
	}
	id := ""
	for i, segment := range segments {
		part := parts[i]
		if !strings.HasPrefix(segment, "{") {
			if part != segment {
				return "", false
			}
			continue
		}
		if strings.TrimSpace(part) == "" {
			return "", false
		}
		if segment == "{id}" {
			id = strings.TrimSpace(part)
		}
	}
	return id, true
}

// controlPlaneRouteFunc handles one authenticated control-plane request under
// the gateway routing timeout.
type controlPlaneRouteFunc func(w http.ResponseWriter, r *http.Request, routingCtx context.Context)

func muxPattern(method, pattern string) string {
	if method == "" {
		return pattern
	}
	return method + " " + pattern
}

// buildControlPlaneMux registers all explicit control-plane API routes on a
// method-aware http.ServeMux. Data-plane traffic never passes through this mux,
// and requests matching no registered pattern are handled separately so
// header-routed data-plane fallback (in combined mode) and catch-all scheduled
// forwarding preserve raw paths without ServeMux canonicalization redirects.
func (s *Server) buildControlPlaneMux() *http.ServeMux {
	mux := http.NewServeMux()

	// Cluster-wide views aggregated or resolved directly by the gateway.
	mux.HandleFunc("GET /sandboxes/metrics", s.wrapControlPlaneRoute(routeSourceGateway, s.handleSandboxMetricsList))
	mux.HandleFunc("GET /sandboxes", s.wrapControlPlaneRoute(routeSourceGateway, s.handleClusterList))
	mux.HandleFunc("GET /v2/sandboxes", s.wrapControlPlaneRoute(routeSourceGateway, s.handleClusterList))
	mux.HandleFunc("GET /nodes", s.wrapControlPlaneRoute(routeSourceGateway, s.handleNodeList))
	mux.HandleFunc("GET /nodes/{nodeID}", s.wrapControlPlaneRoute(routeSourcePath, func(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
		s.handleNodeDetail(w, r, routingCtx, r.PathValue("nodeID"), isLongLivedRequest(r))
	}))

	// Path-routed sandbox and template-build control-plane operations.
	for _, route := range pathRoutes {
		pattern := muxPattern(route.method, route.pattern)
		if (pathRouteMatch{owner: route.owner}).allocatesBuild() {
			mux.HandleFunc(pattern, s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(false, true)))
			continue
		}
		mux.HandleFunc(pattern, s.wrapControlPlaneRoute(routeSourcePath, s.pathOwnedControlPlaneRoute(route.owner)))
	}

	// Snapshot control-plane operations and internal placement lookups.
	mux.HandleFunc("GET /snapshots", s.wrapControlPlaneRoute(routeSourceSchedule, s.snapshotControlPlaneRoute(snapshotOperationList)))
	mux.HandleFunc("GET /snapshots/{snapshotID}", s.wrapControlPlaneRoute(routeSourceSchedule, s.snapshotControlPlaneRoute(snapshotOperationGet)))
	mux.HandleFunc("DELETE /snapshots/{snapshotID}", s.wrapControlPlaneRoute(routeSourceSchedule, s.snapshotControlPlaneRoute(snapshotOperationDelete)))
	mux.HandleFunc("DELETE /templates/{snapshotID}", s.wrapControlPlaneRoute(routeSourceSchedule, s.snapshotControlPlaneRoute(snapshotOperationDelete)))
	mux.HandleFunc("POST /snapshots/{snapshotID}/promote", s.wrapControlPlaneRoute(routeSourceSchedule, s.snapshotControlPlaneRoute(snapshotOperationPromote)))
	mux.HandleFunc(snapshotPlacementPath, s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(false, false)))

	// Sandbox creation routes scheduled with body-derived placement hints.
	mux.HandleFunc("POST /sandboxes", s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(false, true)))
	mux.HandleFunc("POST /v2/sandboxes", s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(false, true)))
	mux.HandleFunc("POST /sandboxes-cold", s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(false, true)))

	// Shared-catalog APIs scheduled sandbox-agnostically onto any active node.
	for _, route := range catalogRoutes {
		mux.HandleFunc(muxPattern(route.method, route.pattern), s.wrapControlPlaneRoute(routeSourceSchedule, s.scheduledControlPlaneRoute(true, false)))
	}

	return mux
}

// wrapControlPlaneRoute enforces gateway control-plane authentication, strips
// any stray sandbox routing headers so the runtime node never misroutes a
// control-plane call onto its header proxy fallback, and bounds routing by
// requestTimeout.
func (s *Server) wrapControlPlaneRoute(source routeSource, fn controlPlaneRouteFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.authorizeControlPlane(w, r) {
			return
		}
		r = stripProxyRoutingHeaders(r)
		setGatewayRouteSource(w, source)
		routingCtx, cancelRouting := context.WithTimeout(r.Context(), s.requestTimeout)
		defer cancelRouting()
		fn(w, r, routingCtx)
	}
}

func (s *Server) authorizeControlPlane(w http.ResponseWriter, r *http.Request) bool {
	if statusCode := s.controlPlaneStatus(r); statusCode != 0 {
		if isTeamKeyCreation(r) {
			s.writeJSONError(w, statusCode, http.StatusText(statusCode))
			return false
		}
		w.WriteHeader(statusCode)
		return false
	}
	return true
}

func stripProxyRoutingHeaders(r *http.Request) *http.Request {
	if !hasProxyRoutingHeaders(r.Header) {
		return r
	}
	cloned := r.Clone(r.Context())
	cloned.Header.Del(headerSandboxID)
	cloned.Header.Del(headerE2BSandboxID)
	cloned.Header.Del(headerTargetPort)
	cloned.Header.Del(headerE2BTargetPort)
	return cloned
}

// matchExplicitControlPlaneRoute checks whether r matches a registered
// control-plane pattern on controlPlaneMux without triggering ServeMux path
// cleaning, 307 redirects, or GET-to-HEAD implicit matching.
func (s *Server) matchExplicitControlPlaneRoute(r *http.Request) (*http.Request, bool) {
	if r.Method == http.MethodConnect {
		return nil, false
	}
	escaped := requestEscapedPath(r)
	if len(escaped) <= 1 || escaped[0] != '/' || strings.HasSuffix(escaped, "/") {
		return nil, false
	}

	rawParts := strings.Split(escaped[1:], "/")
	snapshotRefIdx := snapshotReferenceSegmentIndex(r.Method, rawParts)
	for i, raw := range rawParts {
		if raw == "" || raw == "." || raw == ".." {
			return nil, false
		}
		decoded, err := url.PathUnescape(raw)
		if err != nil || strings.TrimSpace(decoded) == "" {
			return nil, false
		}
		// Only snapshot/template delete, snapshot get, and snapshot promote
		// references may carry encoded slashes (%2F) inside one segment.
		if strings.Contains(decoded, "/") && i != snapshotRefIdx {
			return nil, false
		}
	}

	muxReq := r
	if muxReq.URL.RawPath == "" && muxReq.URL.EscapedPath() != escaped {
		cloned := muxReq.Clone(muxReq.Context())
		cloned.URL.RawPath = escaped
		muxReq = cloned
	}

	h, pattern := s.controlPlaneMux.Handler(muxReq)
	_, isRouteHandler := h.(http.HandlerFunc)
	if pattern == "" || !isRouteHandler {
		return nil, false
	}
	// http.ServeMux implicitly matches HEAD against "GET ..." patterns, whereas
	// AgentENV's explicit GET routes match GET only.
	if r.Method == http.MethodHead && strings.HasPrefix(pattern, "GET ") {
		return nil, false
	}
	return muxReq, true
}

func snapshotReferenceSegmentIndex(method string, rawParts []string) int {
	switch {
	case (method == http.MethodGet || method == http.MethodDelete) && len(rawParts) == 2 && rawParts[0] == "snapshots":
		return 1
	case method == http.MethodDelete && len(rawParts) == 2 && rawParts[0] == "templates":
		return 1
	case method == http.MethodPost && len(rawParts) == 3 && rawParts[0] == "snapshots" && rawParts[2] == "promote":
		return 1
	default:
		return -1
	}
}

func (s *Server) pathOwnedControlPlaneRoute(owner routeOwner) controlPlaneRouteFunc {
	return func(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
		ownerID := strings.TrimSpace(r.PathValue("id"))

		rpcStart := time.Now()
		resp, err := s.queryOnlyScheduler.LookupNode(routingCtx, &schedulerv1.LookupNodeRequest{SandboxId: ownerID})
		recordGatewaySchedulerRPC("LookupNode", rpcStart, err)
		if owner == ownerBuildRead && status.Code(err) == codes.NotFound {
			// Completed and v2 template builds use the shared metadata catalog.
			setGatewayRouteSource(w, routeSourceSchedule)
			s.proxyScheduledControlPlane(w, r, routingCtx, true, false)
			return
		}
		if err != nil {
			s.writeSchedulerError(w, err)
			return
		}

		node := resp.GetNode()
		s.logger.Debug("gateway routed request",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.String("route_source", string(routeSourcePath)),
			zap.String("sandbox_id", ownerID),
			zap.String("node_id", node.GetNodeId()),
			zap.String("upstream_endpoint", node.GetEndpoint()),
		)

		s.forwardControlPlaneToNode(w, r, routingCtx, node, routeSourcePath, proxyRequestOptions{
			recordAssignment: owner == ownerSandboxFork,
			flushImmediately: isLongLivedRequest(r),
		})
	}
}

func (s *Server) snapshotControlPlaneRoute(operation snapshotOperation) controlPlaneRouteFunc {
	return func(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
		snapshotRef := r.PathValue("snapshotID")
		node, ownerBound, routingErr := s.routeSnapshotRequest(routingCtx, r, operation, snapshotRef)
		if routingErr != nil {
			s.logger.Warn("snapshot routing failed",
				zap.String("method", r.Method),
				zap.String("path", r.URL.Path),
				zap.String("snapshot_ref", snapshotRef),
				zap.Error(routingErr),
			)
			if routingErr.statusCode == http.StatusUnauthorized {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			s.writeJSONError(w, routingErr.statusCode, routingErr.message)
			return
		}

		s.logger.Debug("gateway routed request",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.String("route_source", string(routeSourceSchedule)),
			zap.String("sandbox_id", ""),
			zap.String("node_id", node.GetNodeId()),
			zap.String("upstream_endpoint", node.GetEndpoint()),
		)

		s.forwardControlPlaneToNode(w, r, routingCtx, node, routeSourceSchedule, proxyRequestOptions{
			flushImmediately: isLongLivedRequest(r),
			ownerBound:       ownerBound,
		})
	}
}

func (s *Server) scheduledControlPlaneRoute(sandboxAgnostic bool, recordAssignment bool) controlPlaneRouteFunc {
	return func(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
		s.proxyScheduledControlPlane(w, r, routingCtx, sandboxAgnostic, recordAssignment)
	}
}

func (s *Server) proxyScheduledControlPlane(
	w http.ResponseWriter,
	r *http.Request,
	routingCtx context.Context,
	sandboxAgnostic bool,
	recordAssignment bool,
) {
	scheduleReq := &schedulerv1.ScheduleRequest{}
	if sandboxAgnostic {
		scheduleReq.SandboxAgnostic = true
	} else {
		hint, err := buildScheduleHint(r, s.scheduleHintMaxBodyBytes, s.scheduleHintRejectOversized)
		if err != nil {
			if errors.Is(err, errScheduleHintBodyTooLarge) {
				http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			s.logger.Warn("Fatal error when building schedule hint",
				zap.String("method", r.Method),
				zap.String("path", r.URL.Path),
				zap.Error(err),
			)
			http.Error(w, "failed to read request body", http.StatusBadRequest)
			return
		}
		scheduleReq.Hint = hint
	}

	rpcStart := time.Now()
	resp, err := s.scheduler.Schedule(routingCtx, scheduleReq)
	recordGatewaySchedulerRPC("Schedule", rpcStart, err)
	if err != nil {
		s.writeSchedulerError(w, err)
		return
	}
	node := resp.GetNode()

	s.logger.Debug("gateway routed request",
		zap.String("method", r.Method),
		zap.String("path", r.URL.Path),
		zap.String("route_source", string(routeSourceSchedule)),
		zap.String("sandbox_id", ""),
		zap.String("node_id", node.GetNodeId()),
		zap.String("upstream_endpoint", node.GetEndpoint()),
	)

	s.forwardControlPlaneToNode(w, r, routingCtx, node, routeSourceSchedule, proxyRequestOptions{
		recordAssignment: recordAssignment,
		flushImmediately: isLongLivedRequest(r),
	})
}

func (s *Server) forwardControlPlaneToNode(
	w http.ResponseWriter,
	r *http.Request,
	routingCtx context.Context,
	node *schedulerv1.Node,
	source routeSource,
	options proxyRequestOptions,
) {
	decodedPath, escapedPath := upstreamTargetPaths(source, r.URL.Path, requestEscapedPath(r))
	upstreamURL, err := joinUpstream(node.GetEndpoint(), decodedPath, escapedPath, r.URL.RawQuery)
	if err != nil {
		if options.ownerBound {
			s.writeJSONError(w, http.StatusServiceUnavailable, "snapshot owner unavailable")
		} else {
			http.Error(w, "invalid upstream endpoint", http.StatusBadGateway)
		}
		return
	}

	upstreamCtx, cancelUpstream := requestContextForProxy(r, routingCtx, options.flushImmediately)
	defer cancelUpstream()

	s.proxyRequest(w, r.Clone(upstreamCtx), r.Context(), upstreamURL, node, options)
}
