# AgentENV Proxy Design and Usage

This document describes the per-node reverse proxy that forwards requests into individual sandboxes. For the distributed routing layer (gateway to scheduler to node), see [System Architecture](./architecture.md).

## Scope

Each AgentENV node runs a reverse proxy that accepts requests on its API server
and forwards them to sandbox services over the sandbox interaction network. In a
multi-node deployment, the gateway resolves sandbox ownership through the
scheduler and forwards data-plane requests to the owning node's proxy surface.

Current entrypoints:

- `ANY /proxy`
- `ANY /proxy/`
- `ANY /proxy/{*proxy_path}`
- `/health` and `/metrics` with sandbox routing headers
- Any otherwise unmatched path that carries sandbox routing headers
- Host-based sandbox proxy requests when `[sandbox_proxy].domains` is configured:
  `{port}-{sandboxID}.{domain}`

Implementation references:

- `src/api/proxy.rs`
- `src/orchestrator/service.rs`
- `src/orchestrator/proxy.rs`

## Routing Contract

Each proxied request must identify:

- Sandbox ID
- Target port inside the sandbox service plane

Accepted headers:

- `x-agentenv-sandbox-id`
- `x-agentenv-target-port`
- E2B-compatible aliases:
  - `e2b-sandbox-id`
  - `e2b-sandbox-port`

Validation:

- Sandbox ID must be a valid UUID format.
- Target port must parse as `u16` and be greater than `0`.
- A partial header route returns HTTP 400.

Authorization is evaluated by the owning runtime after route parsing:

- Control-plane routes require the deployment `X-API-Key` and do not accept
  sandbox credentials.
- Node Prometheus `/metrics` and health `/health` are public to application
  auth and should be protected separately at the deployment boundary.
- Non-envd application routes require `e2b-traffic-access-token` only when the
  sandbox has private ingress (`allowPublicTraffic: false`).
- The envd port requires `X-Access-Token` only for secure sandboxes.
- `X-API-Key` is never a data-plane credential.

The distributed gateway deliberately does not make sandbox authorization
decisions. It routes data-plane requests, including public ingress and insecure
envd requests with no credential, to the owning runtime. The runtime has the
sandbox metadata needed to apply the policy and performs the authoritative
token validation.

The runtime selects a single sandbox ID and port for authentication and
forwarding. A matching sandbox `Host` takes precedence over routing headers,
including on explicit `/proxy` paths. The configured domain must
match exactly after lowercase normalization and optional trailing-dot removal.
Sandbox IDs in host routes must be valid UUIDs and the target port must fit in
`u16`.

## Runtime Route Model

AgentENV keeps an in-memory runtime route table in orchestrator.

- Route key: `SandboxId`
- Route value: `ProxyTarget` (currently host interaction IP) plus route metadata (`version`, `updated_at`)

Design rule:

- Only `Running` sandboxes publish runtime routes.
- Non-running states rely on metadata fallback (not route-table state).

Lookup behavior (`proxy_lookup_for`):

1. If runtime route exists: `Ready(target)`
2. Else read metadata:
   - no metadata: `NotFound`
   - metadata state is `Running`: `RouteMissing`
   - metadata state is `Paused`: `Paused { auto_resume }`
   - other states: `Unavailable(state)`

This keeps hot-path reads lock-light and avoids reading sandbox instance internals in API request paths.

## Paused Sandbox Auto-Resume

`/proxy` can auto-resume paused sandboxes when lifecycle policy enables it.

- Proxy route resolution does not read sandbox instance internals.
- Orchestrator lookup returns `Paused { auto_resume }`, and proxy decides behavior from that signal.
- Auto-resume is attempted once per request.
- Resume timeout update uses `EnsureMinimum(5 minutes)`:
  - effective sandbox timeout is `max(existing_timeout, 5 minutes)`
- Proxy waits up to:
  - test builds: short unit-test timeout
  - non-test runtime: `60s`

Request outcomes for paused sandboxes:

- `auto_resume = false`: `410 Gone`
- `auto_resume = true` and resume succeeds, then route becomes ready: request is forwarded normally
- `auto_resume = true` but resume/lookup fails: `502 Bad Gateway`
- `auto_resume = true` but resume wait times out: `504 Gateway Timeout`

## Lifecycle Hooks and Race Hardening

Route publication/removal is tied to lifecycle transitions.

- Create/Resume success path:
  - Persist metadata to `Running`
  - Publish runtime route only if the launching sandbox handle is still the current handle
- Pause/Delete/Rollback paths:
  - Atomically detach sandbox handle and runtime route before stop/finalization

Race protections:

- Late route publication from stale handles is blocked via pointer identity check.
- Handle detachment and route removal happen in one critical section to reduce stale-route visibility windows.
- Launch rollback supports both transitional-state rollback and running-state rollback paths.

## HTTP Forwarding Semantics

### Path and Query

- Host routing preserves the entire path through the gateway and runtime,
  including a leading `/proxy` segment.
- For header routing, the gateway adds `/proxy` only when absent. The runtime
  strips one explicit `/proxy` segment and forwards the raw suffix. Both
  `/proxy` and `/proxy/` reach `/`. Unprefixed requests sent directly to
  the runtime's header fallback keep their original path.
- Both modes preserve the query string.

Important details:

- Percent-encoded path segments are preserved.
- Repeated leading slashes are preserved.
  - With header routing, `/proxy//api` forwards as `//api`.
- A configured sandbox host selects the data plane even when the path matches
  a control-plane API. Header routing preserves matched control-plane routes.
- Without a sandbox host, `/health` and `/metrics` are local only when no
  routing headers are present.

### Header Handling

Control-plane routing headers are stripped before forwarding upstream:

- `x-agentenv-sandbox-id`
- `x-agentenv-target-port`
- `e2b-sandbox-id`
- `e2b-sandbox-port`

Sandbox credential handling:

- `e2b-traffic-access-token` is stripped before forwarding.
- A successfully validated secure-envd `X-Access-Token` is forwarded to envd;
  otherwise that header is stripped.
- An `X-API-Key` or `X-Admin-Token` header that carries the admin key or a
  team API key is stripped, whether or not the request authenticates; other
  values are forwarded as application headers. Only values with the team-key
  prefix `e2b_` are looked up in the catalog.

Hop-by-hop headers are stripped on both request and response paths, including:

- Standard hop-by-hop headers (`Connection`, `Upgrade`, `TE`, `Trailer`, `Transfer-Encoding`, `Proxy-Authenticate`, `Proxy-Authorization`, `Keep-Alive`)
- Any extra headers nominated by `Connection`

Forwarded headers are injected:

- `x-forwarded-host`
- `x-forwarded-proto`
- `x-forwarded-method`
- `x-forwarded-uri`

### Streaming

HTTP bodies are proxied as streams (request and response), including SSE and large uploads/downloads.

### Runtime Shutdown

When the runtime shuts down, it pauses its sandboxes. A proxied HTTP request
that is still open then waits for an answer from a sandbox that sends none.
Once that sandbox shutdown has returned, with or without an error, the runtime
ends those requests. A request still waiting for response headers gets
`502 Bad Gateway`. A response body first forwards any data Hyper, the HTTP
library, can return immediately. A complete response already available this way
can finish normally. If Hyper would need to wait, the body ends with an error.
Bytes still waiting in the socket or being processed by Hyper may be lost.

If stopping a sandbox fails, the runtime exits at once. A request still waiting
for response headers then gets no response, and a response already in progress
is cut short.

The server still waits for other HTTP connections to drain. A download whose
client has stopped reading can remain open because Hyper stops polling its
body when the socket fills. Proxy cancellation does not end WebSockets, their
pending handshakes or `CONNECT` tunnels. A pending handshake keeps its existing
30 s limit. An open tunnel stays open until its I/O ends or the process exits.

## WebSocket Semantics

WebSocket upgrade is supported through the same `/proxy` endpoints.

- Client upgrade request is validated and forwarded upstream.
- Bidirectional frame bridging is established after successful upstream handshake.
- Selected subprotocol from upstream is propagated to the client.

Handshake failure behavior:

- If upstream rejects with an HTTP response (for example `401`, `403`, `404`), status/body are forwarded as-is.
- Transport or connection failures return `502 Bad Gateway`.
- Handshake timeout returns `504 Gateway Timeout`.

## CONNECT Semantics

The proxy supports the HTTP `CONNECT` method as a raw TCP tunnel into a
sandbox. Routing headers or a configured sandbox proxy host select the sandbox
and target port. At the gateway, the CONNECT request-target authority supplies
the host route: `CONNECT 8080-<sandbox-id>.<proxy-domain>:443` selects sandbox
port 8080, ignoring the authority port 443. If the authority is not a sandbox
proxy host, routing falls back to the sandbox headers. The proxy only dials
the selected sandbox's interaction address, never the arbitrary authority.

- Routing headers, paused auto-resume, host-based routing, and sandbox
  authorization apply unchanged. Private service ports require the traffic
  access token; secure envd ports require the envd access token before the
  tunnel opens. An API key does not replace either token.
- Only HTTP/1.1 is supported; other versions return `501 Not Implemented`
  (HTTP/2 CONNECT has no upgrade mechanism).
- The upstream TCP connection is established before the `200 OK` reply, so
  an unreachable sandbox port yields an HTTP error instead of a silently
  broken tunnel.
- After `200 OK`, bytes are forwarded bidirectionally with no framing,
  idle timeout, or inspection.
- Multi-node deployments work too: the gateway cannot reuse its
  `httputil.ReverseProxy` path (it only bridges 101 upgrades), so it relays
  CONNECT explicitly — hijack the client connection, replay the CONNECT
  request with routing headers to the owning node, then bridge raw bytes.
  The established tunnel is exempt from the gateway routing timeout.

Tunnel failure behavior:

- Sandbox TCP connect failure returns `502 Bad Gateway`.
- Sandbox TCP connect timeout returns `504 Gateway Timeout`.

## Error Mapping

- `400 Bad Request`
  - Missing/invalid sandbox routing header
  - Missing/invalid target port header
  - Invalid upstream URI construction
- `404 Not Found`
  - Sandbox not found
- `410 Gone`
  - Sandbox is paused and auto-resume is disabled
  - Sandbox exists but is not proxyable in current state
  - The response names that state in the `x-agentenv-sandbox-state` header,
    for example `paused` or `killing`
- `501 Not Implemented`
  - CONNECT over a non-HTTP/1.1 connection
- `502 Bad Gateway`
  - Upstream transport/connect failure
  - Sandbox is `Running` but runtime route is missing (`RouteMissing`)
  - Paused sandbox auto-resume failed
  - Runtime shutdown ended the request before the upstream answered
- `504 Gateway Timeout`
  - Paused sandbox auto-resume timed out
  - Upstream response header timeout
  - Upstream websocket handshake timeout
  - CONNECT sandbox TCP connect timeout

## Usage Examples

### HTTP

```bash
curl -i \
  -H 'e2b-traffic-access-token: <trafficAccessToken>' \
  -H 'x-agentenv-sandbox-id: <sandbox-uuid>' \
  -H 'x-agentenv-target-port: 8080' \
  'http://127.0.0.1:8000/proxy/health?full=true'
```

### E2B-compatible headers

```bash
curl -i \
  -H 'X-API-Key: test-key' \
  -H 'e2b-sandbox-id: <sandbox-uuid>' \
  -H 'e2b-sandbox-port: 8080' \
  'http://127.0.0.1:8000/proxy/status'
```

### WebSocket

Example (generic):

- URL: `ws://127.0.0.1:8000/proxy/ws/echo`
- Headers:
  - `x-agentenv-sandbox-id: <sandbox-uuid>`
  - `x-agentenv-target-port: <port>`
  - API auth headers as required by your deployment

### Host-based

```bash
curl -i \
  -H 'X-API-Key: test-key' \
  'http://8080-<sandbox-uuid>.sandbox.example.com/status'
```

### CONNECT

```bash
curl -i --proxytunnel -x 'http://127.0.0.1:8000' \
  --proxy-header 'x-agentenv-sandbox-id: <sandbox-uuid>' \
  --proxy-header 'x-agentenv-target-port: 8080' \
  --proxy-header 'e2b-traffic-access-token: <trafficAccessToken>' \
  'http://ignored.example/'
```

The host-based route works as well: point the CONNECT authority at
`<port>-<sandbox-uuid>.<proxy-domain>` and no routing headers are needed.

## Testing Notes

Relevant test coverage exists in:

- `src/api/proxy.rs` unit tests (HTTP, SSE, large body, websocket, CONNECT tunnel, headers, path preservation, error mapping)
- `src/orchestrator/service.rs` unit tests (route publication/removal behavior and stale-handle guard)
- Integration lifecycle tests in `tests/integration/orchestrator.rs`
- E2E proxy suite in `scripts/tests/e2e/suites/06_proxy.sh` (header compatibility and paused auto-resume behavior)

For environment-backed integration validation, use repository-prescribed integration targets.
