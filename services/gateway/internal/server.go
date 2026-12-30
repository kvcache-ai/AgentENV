package gateway

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"
	"agentenv/services/shared/schedulererrors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	headerAPIKey               = "X-API-Key"
	headerAdminToken           = "X-Admin-Token"
	headerTeamID               = "X-Team-ID"
	headerTrafficToken         = "e2b-traffic-access-token"
	headerEnvdAccessToken      = "X-Access-Token"
	headerSandboxID            = "x-agentenv-sandbox-id"
	headerE2BSandboxID         = "e2b-sandbox-id"
	headerTargetPort           = "x-agentenv-target-port"
	headerE2BTargetPort        = "e2b-sandbox-port"
	headerNodeID               = "x-agentenv-node-id"
	maxRecordAssignmentTimeout = 5 * time.Second
)

// headerErrorReason is the response header that names the cause of a 503 that
// the gateway writes with the scheduler's own message. The gateway writes it
// when a scheduler call that it needs before it can forward the request failed
// with the gRPC code Unavailable.
//
// A cluster without room and a scheduler outage both end in that 503. The
// message is written for people and may change, so a client reads this header
// to tell the two apart. The reason is a header and not a field of the body
// because existing clients read the body as it is today.
//
// The gateway writes that 503 before it forwards the request to a node, so a
// create that carries the header created no sandbox. The 503s that the gateway
// writes after it has called a node have their own messages and do not carry
// the header.
const headerErrorReason = "x-agentenv-error-reason"

const (
	// errorReasonNoNodes means that the scheduler answered and has no node
	// that it can use for the request.
	errorReasonNoNodes = "no_nodes_available"
	// errorReasonSchedulerUnavailable means that the scheduler gave no answer
	// to act on: the gateway could not reach it, the replica is not the
	// leader, its binding store failed, or a new leader has not rebuilt the
	// state that a lookup needs.
	errorReasonSchedulerUnavailable = "scheduler_unavailable"
)

type routeSource string

const (
	routeSourceHeader   routeSource = "header"
	routeSourceHost     routeSource = "host"
	routeSourcePath     routeSource = "path"
	routeSourceSchedule routeSource = "schedule"
	routeSourceGateway  routeSource = "gateway"
)

type ServerOptions struct {
	APIKey                      string
	RequestTimeout              time.Duration
	MaxResponseSize             int64
	ScheduleHintMaxBodyBytes    int64
	ScheduleHintRejectOversized bool
	DebugMode                   bool
	SandboxProxyDomains         []string
	QueryOnlySchedulerClient    schedulerv1.SchedulerClient
	// ClusterListNodeTimeout bounds each node call of a cluster sandbox list.
	// Zero sets no limit per node, and only RequestTimeout bounds the list.
	ClusterListNodeTimeout time.Duration
}

type Server struct {
	logger             *zap.Logger
	scheduler          schedulerv1.SchedulerClient
	queryOnlyScheduler schedulerv1.SchedulerClient
	httpClient         *http.Client
	apiKey             []byte
	teamKeys           *teamKeyCache
	proxyTransport     *http.Transport
	requestTimeout     time.Duration
	maxRespSize        int64
	// debugMode, when true, enables debug-only behaviors such as exposing
	// the backend node id on proxied responses via the x-agentenv-node-id
	// header. Off by default; toggled via GatewayConfig.DebugMode.
	debugMode           bool
	sandboxProxyDomains []string
	// clusterListNodeTimeout is ServerOptions.ClusterListNodeTimeout.
	clusterListNodeTimeout      time.Duration
	scheduleHintMaxBodyBytes    int64
	scheduleHintRejectOversized bool
}

func NewServer(logger *zap.Logger, schedulerClient schedulerv1.SchedulerClient, options ServerOptions) (*Server, error) {
	if options.APIKey == "" {
		return nil, errors.New("API key is required")
	}
	if options.ScheduleHintMaxBodyBytes == 0 {
		options.ScheduleHintMaxBodyBytes = config.DefaultGatewayScheduleHintMaxBodyBytes
	}
	if options.ScheduleHintMaxBodyBytes < 0 || options.ScheduleHintMaxBodyBytes == math.MaxInt64 {
		return nil, errors.New("schedule hint max body bytes must be greater than zero and less than 9223372036854775807")
	}
	sandboxProxyDomains, err := normalizeProxyDomains(options.SandboxProxyDomains)
	if err != nil {
		return nil, err
	}

	queryOnlyScheduler := options.QueryOnlySchedulerClient
	if queryOnlyScheduler == nil {
		queryOnlyScheduler = schedulerClient
	}

	proxyTransport := newProxyTransport()
	return &Server{
		teamKeys:            newTeamKeyCache(),
		logger:              logger,
		scheduler:           schedulerClient,
		queryOnlyScheduler:  queryOnlyScheduler,
		httpClient:          &http.Client{Transport: proxyTransport},
		proxyTransport:      proxyTransport,
		requestTimeout:      options.RequestTimeout,
		maxRespSize:         options.MaxResponseSize,
		apiKey:              []byte(options.APIKey),
		debugMode:           options.DebugMode,
		sandboxProxyDomains: sandboxProxyDomains,

		clusterListNodeTimeout:      options.ClusterListNodeTimeout,
		scheduleHintMaxBodyBytes:    options.ScheduleHintMaxBodyBytes,
		scheduleHintRejectOversized: options.ScheduleHintRejectOversized,
	}, nil
}

// newProxyTransport builds the transport shared by all reverse proxies
// created by proxyRequest and by the gateway's own requests to nodes, such as
// team-key lookups. The net/http defaults (MaxIdleConns: 100,
// MaxIdleConnsPerHost: 2) are sized for a single application talking to a
// handful of hosts; a gateway fans out to many nodes with high per-node
// concurrency, so undersized idle pools cause constant connection churn and
// can surface spurious "http: putIdleConn: too many idle connections"
// failures on unrelated in-flight requests (see golang/go#13801 and
// golang/go#6785).
func newProxyTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Unbounded globally; per-host usage is bounded by MaxIdleConnsPerHost
	// and IdleConnTimeout (90s by default).
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 128
	return transport
}

func (s *Server) SandboxProxyDomains() []string {
	return s.sandboxProxyDomains
}

func (s *Server) Handler() http.Handler {
	// We avoid http.ServeMux because it normalizes request paths (e.g.
	// decoding %2F → / and issuing 301 redirects), which breaks proxy
	// forwarding of percent-encoded path segments such as /files/%2F.
	return s.instrumentGatewayHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.isLocalGatewayEndpointRequest(r) {
			if r.URL.Path == "/health" {
				// Keep load balancer health checks local when they are not sandbox-routed.
				w.WriteHeader(http.StatusNoContent)
			} else {
				// Gateway Prometheus metrics use the separate metrics listener. Keep
				// this path unavailable on the public HTTP listener unless it is
				// explicitly routed to a sandbox.
				http.NotFound(w, r)
			}
			return
		}
		s.handleProxy(w, r)
	}))
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, value any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(value); err != nil {
		s.logger.Warn("encode json response failed",
			zap.Error(err),
			zap.Int("status", status),
		)
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := buf.WriteTo(w); err != nil {
		s.logger.Warn("write json response failed",
			zap.Error(err),
			zap.Int("status", status),
		)
	}
}

func (s *Server) handleProxy(w http.ResponseWriter, r *http.Request) {
	longLived := isWebSocketRequest(r) || isStreamingRequest(r)
	routingCtx, cancelRouting := context.WithTimeout(r.Context(), s.requestTimeout)
	defer cancelRouting()

	hostRoute, hostRouteErr := s.hostRouteForRequest(r)
	if hostRouteErr != nil {
		setGatewayRouteSource(w, routeSourceHost)
		s.logger.Debug("host routing rejected",
			zap.String("host", r.Host),
			zap.Error(hostRouteErr),
			zap.Int("status", http.StatusBadRequest),
		)
		http.Error(w, hostRouteErr.Error(), http.StatusBadRequest)
		return
	}

	operation, snapshotRef := snapshotRequestOperation(r)
	route, pathRouted := matchPathRoute(r.Method, r.URL.Path)
	nodeID, nodeDetail := isNodeDetailRequest(r)
	var listHandler func(http.ResponseWriter, *http.Request, context.Context)
	var sandboxID string
	routeSource := routeSourceSchedule

	// A sandbox host owns its entire path. On the API host, only unmatched
	// paths can fall back to routing headers.
	switch {
	case hostRoute != nil:
		s.logHostRoutingHeaderConflicts(r, hostRoute)
		routeSource, sandboxID = routeSourceHost, hostRoute.sandboxID
	case isSandboxMetricsListRequest(r):
		listHandler = s.handleSandboxMetricsList
	case isClusterListRequest(r):
		listHandler = s.handleClusterList
	case isNodeListRequest(r):
		listHandler = s.handleNodeList
	case nodeDetail:
		routeSource = routeSourcePath
	case pathRouted && !route.allocatesBuild():
		routeSource, sandboxID = routeSourcePath, route.id
	case route.allocatesBuild(), operation != snapshotOperationNone,
		isCatalogRequest(r), isSandboxCreateRequest(r), r.URL.Path == snapshotPlacementPath:
		// Keep control-plane requests on the scheduler even with routing headers.
	case isExplicitProxyPath(r.URL.Path) || hasProxyRoutingHeaders(r.Header):
		routeSource = routeSourceHeader
		id, err := headerRouteSandboxID(r.Header)
		if err != nil {
			setGatewayRouteSource(w, routeSourceHeader)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sandboxID = id
	}

	if !isDataPlaneRouteSource(routeSource) {
		if status := s.controlPlaneStatus(r); status != 0 {
			if isTeamKeyCreation(r) {
				s.writeJSONError(w, status, http.StatusText(status))
				return
			}
			w.WriteHeader(status)
			return
		}
		// A control-plane request must never trigger the node's header fallback.
		if hasProxyRoutingHeaders(r.Header) {
			r = r.Clone(r.Context())
			r.Header.Del(headerSandboxID)
			r.Header.Del(headerE2BSandboxID)
			r.Header.Del(headerTargetPort)
			r.Header.Del(headerE2BTargetPort)
		}
	}

	if listHandler != nil {
		setGatewayRouteSource(w, routeSourceGateway)
		listHandler(w, r, routingCtx)
		return
	}
	setGatewayRouteSource(w, routeSource)
	if nodeDetail && routeSource == routeSourcePath {
		s.handleNodeDetail(w, r, routingCtx, nodeID, longLived)
		return
	}

	hasSandbox := sandboxID != ""
	buildReadRequest := routeSource == routeSourcePath && route.owner == ownerBuildRead
	var node *schedulerv1.Node
	ownerBound := false
	buildReadFallback := false

	if hasSandbox {
		rpcStart := time.Now()
		resp, err := s.queryOnlyScheduler.LookupNode(routingCtx, &schedulerv1.LookupNodeRequest{SandboxId: sandboxID})
		recordGatewaySchedulerRPC("LookupNode", rpcStart, err)
		if buildReadRequest && status.Code(err) == codes.NotFound {
			// Completed and v2 template builds use the shared metadata catalog.
			hasSandbox = false
			buildReadFallback = true
			routeSource = routeSourceSchedule
			setGatewayRouteSource(w, routeSource)
		} else if err != nil {
			s.writeSchedulerError(w, err)
			return
		} else {
			node = resp.GetNode()
		}
	}
	if !hasSandbox {
		if operation != snapshotOperationNone {
			routedNode, routedOwnerBound, routingErr := s.routeSnapshotRequest(
				routingCtx, r, operation, snapshotRef,
			)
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
				setErrorReason(w, routingErr.reason)
				s.writeJSONError(w, routingErr.statusCode, routingErr.message)
				return
			}
			node = routedNode
			ownerBound = routedOwnerBound
		} else {
			// Shared-catalog APIs and completed build reads have no sandbox
			// placement signal; keep them off the resource-filtered path.
			scheduleReq := &schedulerv1.ScheduleRequest{}
			if buildReadFallback || isCatalogRequest(r) {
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
			node = resp.GetNode()
		}
	}

	s.logger.Debug("gateway routed request",
		zap.String("method", r.Method),
		zap.String("path", r.URL.Path),
		zap.String("route_source", string(routeSource)),
		zap.String("sandbox_id", sandboxID),
		zap.String("node_id", node.GetNodeId()),
		zap.String("upstream_endpoint", node.GetEndpoint()),
	)

	if r.Method == http.MethodConnect && isDataPlaneRouteSource(routeSource) {
		s.relayDataPlaneConnect(w, r, routingCtx, node, hostRoute)
		return
	}

	decodedPath, escapedPath := upstreamTargetPaths(routeSource, r.URL.Path, requestEscapedPath(r))
	upstreamURL, err := joinUpstream(node.GetEndpoint(), decodedPath, escapedPath, r.URL.RawQuery)
	if err != nil {
		if ownerBound {
			s.writeJSONError(w, http.StatusServiceUnavailable, "snapshot owner unavailable")
		} else {
			http.Error(w, "invalid upstream endpoint", http.StatusBadGateway)
		}
		return
	}

	// Data-plane requests may legitimately wait for a guest service longer than
	// the route-resolution deadline. Keep the client context after the node has
	// been selected; control-plane and scheduled requests retain the bounded
	// gateway request timeout.
	upstreamCtx, cancelUpstream := requestContextForProxy(
		r,
		routingCtx,
		longLived || isDataPlaneRouteSource(routeSource),
	)
	defer cancelUpstream()

	s.proxyRequest(
		w,
		r.Clone(upstreamCtx),
		r.Context(),
		upstreamURL,
		node,
		proxyRequestOptions{
			recordAssignment: shouldRecordAssignment(r, routeSource, hasSandbox),
			hostRoute:        hostRoute,
			flushImmediately: longLived,
			ownerBound:       ownerBound,
		},
	)
}

func (s *Server) writeJSONError(w http.ResponseWriter, statusCode int, message string) {
	s.writeJSON(w, statusCode, struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}{
		Code:    statusCode,
		Message: message,
	})
}

func (s *Server) writeSchedulerError(w http.ResponseWriter, err error) {
	response := schedulerResponseError(err)
	setErrorReason(w, response.reason)
	http.Error(w, response.message, response.statusCode)
}

// setErrorReason sets the headerErrorReason response header. An empty reason
// sets nothing, so only the errors that have a reason carry the header.
func setErrorReason(w http.ResponseWriter, reason string) {
	if reason != "" {
		w.Header().Set(headerErrorReason, reason)
	}
}

func schedulerResponseError(err error) *proxyResponseError {
	code, message, reason := http.StatusBadGateway, "scheduler error", ""
	st, ok := status.FromError(err)
	if !ok {
		message = "scheduler unavailable"
	} else {
		switch st.Code() {
		case codes.InvalidArgument:
			code, message = http.StatusBadRequest, st.Message()
		case codes.NotFound:
			code, message = http.StatusNotFound, st.Message()
		case codes.ResourceExhausted:
			code, message = http.StatusTooManyRequests, st.Message()
		case codes.Unavailable:
			code, message = http.StatusServiceUnavailable, st.Message()
			// The scheduler marks only its own answer that it has no node.
			// Every other Unavailable status comes from a scheduler that
			// could not answer the call, or from the gRPC client. A scheduler
			// that does not mark its answers also lands here when it has no
			// node.
			reason = errorReasonSchedulerUnavailable
			if schedulererrors.IsNoNodes(err) {
				reason = errorReasonNoNodes
			}
		}
	}
	return &proxyResponseError{statusCode: code, message: message, reason: reason, cause: err}
}

type proxyRequestOptions struct {
	recordAssignment bool
	hostRoute        *hostRoute
	flushImmediately bool
	ownerBound       bool
}

func (s *Server) proxyRequest(
	w http.ResponseWriter,
	proxyReq *http.Request,
	originalCtx context.Context,
	target string,
	node *schedulerv1.Node,
	options proxyRequestOptions,
) {
	upstreamURL, err := url.Parse(target)
	if err != nil {
		http.Error(w, "invalid upstream endpoint", http.StatusBadGateway)
		return
	}

	proxy := &httputil.ReverseProxy{
		Transport: s.proxyTransport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.Out.URL.Scheme = upstreamURL.Scheme
			req.Out.URL.Host = upstreamURL.Host
			req.Out.URL.Path = upstreamURL.Path
			req.Out.URL.RawPath = upstreamURL.RawPath
			req.Out.URL.RawQuery = upstreamURL.RawQuery
			req.Out.Host = req.In.Host
			injectForwardedHeaders(req.Out.Header, req.In)
			if options.hostRoute != nil {
				req.Out.Header.Set(headerSandboxID, options.hostRoute.sandboxID)
				req.Out.Header.Set(headerTargetPort, strconv.Itoa(options.hostRoute.targetPort))
			}
		},
		FlushInterval: flushInterval(options.flushImmediately),
		ModifyResponse: func(resp *http.Response) error {
			// In debug mode, expose the upstream node id on the response so
			// operators can tell which backend node served a given request.
			// This is purely for debugging/observability and is not consumed
			// by the client.
			if s.debugMode {
				if nodeID := node.GetNodeId(); nodeID != "" {
					resp.Header.Set(headerNodeID, nodeID)
				}
			}
			if !options.recordAssignment || resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return nil
			}
			return s.recordAssignmentFromResponse(originalCtx, resp, node, proxyReq.Method, proxyReq.URL.Path)
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(err, context.Canceled) {
				logLevel := zap.WarnLevel
				if isStreamInputProxyRequest(proxyReq) {
					logLevel = zap.DebugLevel
				}
				s.logger.Log(logLevel, "proxy request closed by client",
					zap.Error(err),
					zap.String("node", node.GetNodeId()),
					zap.String("path", proxyReq.URL.Path),
					zap.String("target", upstreamURL.String()),
				)
				return
			}

			var proxyErr *proxyResponseError
			if errors.As(err, &proxyErr) {
				http.Error(rw, proxyErr.message, proxyErr.statusCode)
				return
			}

			fields := []zap.Field{
				zap.Error(err),
				zap.String("node", node.GetNodeId()),
				zap.String("path", proxyReq.URL.Path),
				zap.String("target", upstreamURL.String()),
			}
			if options.ownerBound {
				s.logger.Warn("snapshot owner proxy request failed", fields...)
				s.writeJSONError(rw, http.StatusServiceUnavailable, "snapshot owner unavailable")
				return
			}

			if errors.Is(err, context.DeadlineExceeded) || errors.Is(proxyReq.Context().Err(), context.DeadlineExceeded) {
				s.logger.Warn("proxy request timed out", fields...)
				http.Error(rw, "upstream timeout", http.StatusGatewayTimeout)
				return
			}

			s.logger.Warn("proxy request failed", fields...)
			http.Error(rw, "upstream unavailable", http.StatusBadGateway)
		},
	}

	proxyStart := time.Now()
	route := gatewayRouteLabel(proxyReq.URL.Path)
	proxy.ServeHTTP(w, proxyReq)
	recordGatewayUpstreamProxy(route, proxyStart, w, proxyReq.Context())
}

func isStreamInputProxyRequest(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == "/process.Process/StreamInput"
}

type proxyResponseError struct {
	statusCode int
	message    string
	// reason is the headerErrorReason value of an error that
	// schedulerResponseError built. It is empty for every other error.
	reason string
	cause  error
}

func (e *proxyResponseError) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return e.message
}

func (s *Server) recordAssignmentFromResponse(ctx context.Context, resp *http.Response, node *schedulerv1.Node, requestMethod, requestPath string) error {
	recordCtx, cancelRecord := context.WithTimeout(ctx, recordAssignmentTimeout(s.requestTimeout))
	defer cancelRecord()
	route, _ := matchPathRoute(requestMethod, requestPath)
	if route.owner == ownerNewBuild {
		if err := s.recordAssignment(recordCtx, route.id, node, "template_build"); err != nil {
			return &proxyResponseError{statusCode: http.StatusServiceUnavailable, message: "failed to route allocated build", cause: err}
		}
		return nil
	}
	if route.owner == ownerNewBuildConfirmed {
		buildID := strings.TrimSpace(resp.Header.Get("x-agentenv-build-id"))
		if buildID == "" {
			return &proxyResponseError{statusCode: http.StatusBadGateway, message: "upstream build response is missing its build ID"}
		}
		if buildID != route.id {
			return &proxyResponseError{statusCode: http.StatusBadGateway, message: "upstream build response ID does not match the request"}
		}
		if err := s.recordAssignment(recordCtx, buildID, node, "template_build"); err != nil {
			return &proxyResponseError{statusCode: http.StatusServiceUnavailable, message: "failed to route allocated build", cause: err}
		}
		return nil
	}

	if sandboxID, ok := sandboxIDFromHeaders(resp.Header); ok {
		s.recordAssignment(recordCtx, sandboxID, node, "response_header")
		return nil
	}

	body, truncated, err := readBodyWithLimit(resp.Body, s.maxRespSize)
	if err != nil {
		return &proxyResponseError{
			statusCode: http.StatusBadGateway,
			message:    "failed to read upstream response",
			cause:      err,
		}
	}
	if truncated {
		s.logger.Warn("upstream response exceeded configured forwarding limit",
			zap.Int64("max_response_size_bytes", s.maxRespSize),
			zap.Int64("upstream_content_length", resp.ContentLength),
			zap.String("content_type", resp.Header.Get("Content-Type")),
		)
		return &proxyResponseError{
			statusCode: http.StatusBadGateway,
			message:    "upstream response too large",
		}
	}
	_ = resp.Body.Close()

	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	resp.Header.Set("Content-Length", strconv.Itoa(len(body)))

	ids := extractSandboxIDsFromResponse(body)
	if route.owner == ownerSandboxFork {
		ids = extractForkSandboxIDsFromResponse(body)
	}
	for _, sandboxID := range ids {
		s.recordAssignment(recordCtx, sandboxID, node, "response_body")
	}
	return nil
}

func (s *Server) recordAssignment(ctx context.Context, sandboxID string, node *schedulerv1.Node, source string) error {
	rpcStart := time.Now()
	_, err := s.scheduler.RecordAssignment(ctx, &schedulerv1.RecordAssignmentRequest{SandboxId: sandboxID, Node: node})
	recordGatewaySchedulerRPC("RecordAssignment", rpcStart, err)
	if err != nil {
		s.logger.Warn("record assignment failed", zap.Error(err), zap.String("sandbox_id", sandboxID), zap.String("node_id", node.GetNodeId()))
		return err
	}

	s.logger.Debug("gateway recorded sandbox assignment",
		zap.String("sandbox_id", sandboxID),
		zap.String("node_id", node.GetNodeId()),
		zap.String("source", source),
	)
	return nil
}

func readBodyWithLimit(src io.Reader, limit int64) ([]byte, bool, error) {
	if limit <= 0 {
		body, err := io.ReadAll(src)
		return body, false, err
	}
	body, err := io.ReadAll(io.LimitReader(src, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(body)) > limit {
		return nil, true, nil
	}
	return body, false, nil
}

func recordAssignmentTimeout(requestTimeout time.Duration) time.Duration {
	if requestTimeout <= 0 {
		return maxRecordAssignmentTimeout
	}
	if requestTimeout < maxRecordAssignmentTimeout {
		return requestTimeout
	}
	return maxRecordAssignmentTimeout
}

func flushInterval(flushImmediately bool) time.Duration {
	if flushImmediately {
		return -1
	}
	return 0
}

func isSandboxCreateRequest(r *http.Request) bool {
	path := r.URL.Path
	return r.Method == http.MethodPost && (path == "/sandboxes" || path == "/v2/sandboxes" || path == "/sandboxes-cold")
}

func shouldRecordAssignment(r *http.Request, routeSource routeSource, hasSandbox bool) bool {
	if isDataPlaneRouteSource(routeSource) {
		return false
	}
	route, _ := matchPathRoute(r.Method, r.URL.Path)
	if route.allocatesBuild() {
		return true
	}
	if !hasSandbox {
		return isSandboxCreateRequest(r)
	}
	if r.Method != http.MethodPost || routeSource != routeSourcePath {
		return false
	}

	// Fork is routed by the source sandbox but creates child sandbox assignments.
	return route.owner == ownerSandboxFork
}

// Validate both routing headers before looking up the sandbox.
func headerRouteSandboxID(h http.Header) (string, error) {
	id, ok := sandboxIDFromHeaders(h)
	if !ok {
		return "", errors.New("sandbox id header required")
	}
	port, ok := targetPortFromHeaders(h)
	if !ok {
		return "", errors.New("target port header required")
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return "", errors.New("invalid target port routing header")
	}
	return id, nil
}

func sandboxIDFromHeaders(h http.Header) (string, bool) {
	for _, name := range []string{headerSandboxID, headerE2BSandboxID} {
		v := strings.TrimSpace(h.Get(name))
		if v != "" {
			return v, true
		}
	}
	return "", false
}

func hasProxyRoutingHeaders(h http.Header) bool {
	return h.Values(headerSandboxID) != nil || h.Values(headerE2BSandboxID) != nil ||
		h.Values(headerTargetPort) != nil || h.Values(headerE2BTargetPort) != nil
}

func targetPortFromHeaders(h http.Header) (string, bool) {
	for _, name := range []string{headerTargetPort, headerE2BTargetPort} {
		v := strings.TrimSpace(h.Get(name))
		if v != "" {
			return v, true
		}
	}
	return "", false
}

func (s *Server) logHostRoutingHeaderConflicts(r *http.Request, route *hostRoute) {
	headerSandboxIDValue, hasHeaderSandboxID := sandboxIDFromHeaders(r.Header)
	headerTargetPortValue, hasHeaderTargetPort := targetPortFromHeaders(r.Header)

	hostTargetPortValue := strconv.Itoa(route.targetPort)
	sandboxIDConflict := hasHeaderSandboxID && headerSandboxIDValue != route.sandboxID
	targetPortConflict := hasHeaderTargetPort && headerTargetPortValue != hostTargetPortValue
	if !sandboxIDConflict && !targetPortConflict {
		return
	}

	s.logger.Debug("host routing overrides conflicting routing headers",
		zap.String("host", r.Host),
		zap.String("host_sandbox_id", route.sandboxID),
		zap.String("host_target_port", hostTargetPortValue),
		zap.String("header_sandbox_id", headerSandboxIDValue),
		zap.String("header_target_port", headerTargetPortValue),
		zap.Bool("sandbox_id_conflict", sandboxIDConflict),
		zap.Bool("target_port_conflict", targetPortConflict),
	)
}

func isDataPlaneRouteSource(routeSource routeSource) bool {
	return routeSource == routeSourceHeader || routeSource == routeSourceHost
}

// A sandbox host already selects the data plane, so its entire path belongs
// to the application. Only header routes use the node's /proxy prefix.
func upstreamTargetPaths(source routeSource, path, escapedPath string) (string, string) {
	if source == routeSourceHeader && !isExplicitProxyPath(path) {
		return "/proxy" + path, "/proxy" + escapedPath
	}
	return path, escapedPath
}

func joinUpstream(endpoint string, path string, escapedPath string, rawQuery string) (string, error) {
	base, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	if base.Scheme == "" || base.Host == "" {
		return "", errors.New("endpoint must include scheme and host")
	}
	baseEscapedPath := base.EscapedPath()
	base.Path = joinURLPath(base.Path, path)
	if escapedPath != "" {
		base.RawPath = joinURLPath(baseEscapedPath, escapedPath)
	}
	base.RawQuery = rawQuery
	return base.String(), nil
}

func requestEscapedPath(r *http.Request) string {
	if raw := r.URL.RawPath; raw != "" {
		return raw
	}
	if uri := strings.TrimSpace(r.RequestURI); uri != "" {
		if parsed, err := url.ParseRequestURI(uri); err == nil {
			if escaped := parsed.EscapedPath(); escaped != "" {
				return escaped
			}
		}
	}
	if escaped := r.URL.EscapedPath(); escaped != "" {
		return escaped
	}
	return "/"
}

func joinURLPath(basePath, path string) string {
	switch {
	case strings.HasSuffix(basePath, "/") && strings.HasPrefix(path, "/"):
		return basePath + strings.TrimPrefix(path, "/")
	case !strings.HasSuffix(basePath, "/") && !strings.HasPrefix(path, "/"):
		if basePath == "" {
			return "/" + path
		}
		return basePath + "/" + path
	default:
		if basePath == "" {
			return "/" + strings.TrimPrefix(path, "/")
		}
		return basePath + path
	}
}

func injectForwardedHeaders(h http.Header, r *http.Request) {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	setXForwardedFor(h, r.RemoteAddr)
	h.Set("X-Forwarded-Host", r.Host)
	h.Set("X-Forwarded-Proto", scheme)
	h.Set("X-Forwarded-Method", r.Method)
	h.Set("X-Forwarded-URI", r.URL.RequestURI())
}

func setXForwardedFor(h http.Header, remoteAddr string) {
	host := strings.TrimSpace(remoteAddr)
	if parsedHost, _, err := net.SplitHostPort(remoteAddr); err == nil {
		host = parsedHost
	}
	if host == "" {
		h.Del("X-Forwarded-For")
		return
	}
	h.Set("X-Forwarded-For", host)
}

func requestContextForProxy(r *http.Request, routingCtx context.Context, streaming bool) (context.Context, context.CancelFunc) {
	if streaming {
		return r.Context(), func() {}
	}
	return routingCtx, func() {}
}

func isStreamingRequest(r *http.Request) bool {
	contentType := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if strings.HasPrefix(contentType, "application/grpc") {
		return true
	}
	if strings.HasPrefix(contentType, "application/connect+") {
		return true
	}
	if strings.TrimSpace(r.Header.Get("Connect-Protocol-Version")) != "" {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Accept")), "text/event-stream") {
		return true
	}
	if headerContainsToken(r.Header, "Te", "trailers") {
		return true
	}
	return false
}

func isWebSocketRequest(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") &&
		headerContainsToken(r.Header, "Connection", "upgrade")
}

func headerContainsToken(h http.Header, name string, want string) bool {
	for _, v := range h.Values(name) {
		for _, token := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

func extractSandboxIDsFromResponse(body []byte) []string {
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil
	}
	var ids []string
	appendSandboxID := func(value any) {
		if id, ok := value.(string); ok && strings.TrimSpace(id) != "" {
			ids = append(ids, id)
		}
	}
	for _, key := range []string{"sandboxID", "sandboxId", "sandbox_id"} {
		appendSandboxID(payload[key])
	}
	if data, ok := payload["data"].(map[string]any); ok {
		for _, key := range []string{"sandboxID", "sandboxId", "sandbox_id"} {
			appendSandboxID(data[key])
		}
	}
	appendSandboxIDsFromArray := func(value any) {
		items, ok := value.([]any)
		if !ok {
			return
		}
		for _, item := range items {
			object, ok := item.(map[string]any)
			if !ok {
				continue
			}
			for _, key := range []string{"sandboxID", "sandboxId", "sandbox_id"} {
				appendSandboxID(object[key])
			}
		}
	}
	appendSandboxIDsFromArray(payload["sandboxes"])
	if data, ok := payload["data"].(map[string]any); ok {
		appendSandboxIDsFromArray(data["sandboxes"])
	}
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	unique := ids[:0]
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique
}

type forkAssignmentResult struct {
	Sandbox *struct {
		SandboxID string `json:"sandboxID"`
	} `json:"sandbox"`
}

func extractForkSandboxIDsFromResponse(body []byte) []string {
	var results []forkAssignmentResult
	if err := json.Unmarshal(body, &results); err != nil {
		return nil
	}
	ids := make([]string, 0, len(results))
	seen := make(map[string]struct{}, len(results))
	for _, result := range results {
		if result.Sandbox == nil {
			continue
		}
		id := strings.TrimSpace(result.Sandbox.SandboxID)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids
}

func singleHeaderMatches(headers http.Header, name string, expected []byte) bool {
	values := headers.Values(name)
	if len(values) != 1 || len(values[0]) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(values[0]), expected) == 1
}

func isExplicitProxyPath(path string) bool {
	return path == "/proxy" || strings.HasPrefix(path, "/proxy/")
}

// isAdminRoute reports operator routes that only admin credentials may call.
// It also matches every request the gateway dispatches as a node route, so the
// two cannot drift apart.
func isAdminRoute(r *http.Request) bool {
	path := r.URL.Path
	if path == "/nodes" || strings.HasPrefix(path, "/nodes/") ||
		path == "/admin" || strings.HasPrefix(path, "/admin/") ||
		path == "/unstable/admin" || strings.HasPrefix(path, "/unstable/admin/") {
		return true
	}
	if isNodeListRequest(r) {
		return true
	}
	_, nodeDetail := isNodeDetailRequest(r)
	return nodeDetail
}

func isTeamKeyCreation(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == "/api-keys"
}

// controlPlaneStatus validates a control-plane credential before scheduling
// or fanning out, and returns 0 when the request may proceed. A runtime node
// says who a team key authenticates as. Nodes repeat the check on the request
// itself and enforce resource ownership.
func (s *Server) controlPlaneStatus(r *http.Request) int {
	hasAdminToken := len(r.Header.Values(headerAdminToken)) > 0
	if hasAdminToken && !singleHeaderMatches(r.Header, headerAdminToken, s.apiKey) {
		return http.StatusUnauthorized
	}
	if hasAdminToken || singleHeaderMatches(r.Header, headerAPIKey, s.apiKey) {
		// The deployment credential issues keys via the admin API only.
		if isTeamKeyCreation(r) {
			return http.StatusUnauthorized
		}
		return 0
	}
	values := r.Header.Values(headerAPIKey)
	if len(values) != 1 || values[0] == "" {
		return http.StatusUnauthorized
	}
	// The lookup uses the request context rather than handleProxy's routing
	// deadline, so bound it here.
	ctx := r.Context()
	if s.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.requestTimeout)
		defer cancel()
	}
	key, err := s.teamKeys.resolve(values[0], func() (teamKey, error) {
		return s.lookupTeamKey(ctx, values[0])
	})
	switch {
	case err != nil:
		s.logger.Warn("resolve team API key failed", zap.Error(err))
		return http.StatusServiceUnavailable
	case key.status != http.StatusOK:
		return key.status
	case isAdminRoute(r) && !key.admin:
		// Keys of admin teams have the admin key's rights.
		return http.StatusForbidden
	}
	return 0
}
