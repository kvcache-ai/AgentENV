# services

Go implementation of a distributed Gateway and pluggable Scheduler for AgentENV.

## Features

- Gateway routes control-plane requests by real-time scheduling.
- Gateway aggregates `GET /sandboxes` and `GET /v2/sandboxes` across all scheduler nodes.
- Gateway aggregates `GET /nodes` across all observed nodes in the scheduler.
- Gateway proxies node details and sandbox lists to the runtime. The scheduler coordinates admission changes.
- Gateway routes sandbox requests by existing sandbox-to-node binding.
- Scheduler exposes gRPC API and supports pluggable strategy providers.
- Built-in strategies in v1: round_robin and random.
- Scheduler supports both static node configuration and Kubernetes EndpointSlice discovery.
- Scheduler sandbox binding store can be in-memory or Redis-backed.
- Scheduler can run as a primary read/write service or as query-only replicas that serve only `LookupNode` from Redis.
- Scheduler observes node health and sandbox roster from heartbeats, and drops expired sandbox-to-node bindings on heartbeat, node unregistration, or lookup.
- HTTP, WebSocket, and HTTP/1.1 CONNECT forwarding.
- Optional gateway HTTPS with manual certificates or CertMagic automatic issuance
  and renewal. Local HTTP remains the default. See [Gateway HTTPS](#gateway-https).

## Header compatibility

Header routing requires both a sandbox ID (`x-agentenv-sandbox-id` or
`e2b-sandbox-id`) and a target port (`x-agentenv-target-port` or
`e2b-sandbox-port`). An incomplete proxy request returns HTTP 400.

When `gateway.sandbox_proxy_domains` is configured, gateway also accepts host-based sandbox
data-plane URLs in the form `{port}-{sandboxID}.{proxy_domain}`. The host-derived
sandbox ID and port take precedence over conflicting routing headers; the gateway logs
that conflict at debug level and forwards the original host and path to the backend
node. Configure the same proxy domains in `gateway.sandbox_proxy_domains` and
the runtime's `[sandbox_proxy].domains` so both recognize the host. On a sandbox
host, `/proxy/files` reaches the application as `/proxy/files`. With header routing
on the base API host, it reaches the application as `/files`.

Host-based routing requires the sandbox ID to be RFC 952/1123 DNS-label compatible
(`[a-z0-9]([a-z0-9-]*[a-z0-9])?`), and the full `{port}-{sandboxID}` label must fit
within the 63-character DNS label limit.

On the base API host, matched control-plane routes still require an API key
even when sandbox routing headers are present. To reach an application path
that overlaps a control-plane API, use a sandbox host or prefix the path
with `/proxy` when using routing headers.

HTTP CONNECT data-plane requests are supported as raw TCP tunnels into the sandbox.
The CONNECT authority's host (`CONNECT host:port`) is the routing source for these
requests: when it names a sandbox proxy host (`{port}-{sandboxID}.{proxy_domain}`),
the sandbox and port are derived from the host label and the authority port itself
is ignored (e.g. `CONNECT 8080-<sandbox-id>.example.com:443` tunnels to sandbox
`<sandbox-id>` port 8080). Authorities that do not name a sandbox proxy host fall
back to the sandbox routing headers. Since the reverse proxy only bridges 101
upgrades, the gateway
relays CONNECT explicitly: it hijacks the client connection, replays the CONNECT
request with routing headers to the owning node, forwards the node's response head,
and then bridges bytes bidirectionally. The routing timeout bounds node lookup and
the initial dial and response handshake but does not apply to an established
tunnel. CONNECT currently requires an `http://` node endpoint.

## Build

Prerequisites:

- Go 1.25+ (see `go.mod`)

Commands (from `services/`):

```bash
make tidy
make proto
make build      # builds gateway, scheduler and the Compose planner
make test       # tests gateway, scheduler, the Compose planner, and shared packages
```

The Compose planner (`bin/aenv-compose-plan`) is not a control-plane service:
`aenv compose` runs it on the CLI machine. It takes Docker Compose's project
flags (`-f`, `--project-directory`, `--env-file`, `-p`, `--profile`), loads the
project from them, the process environment and the working directory as Docker
Compose does, writes the plan JSON to stdout and warnings to stderr, and exits
with status 65 for a Compose project the sandbox cannot run, or 1 for any other
failure.

Per-service (from `services/gateway/` or `services/scheduler/`):

```bash
make build
make test
```

### Scheduler throughput benchmark

From `services/`, run:

```bash
go test ./scheduler/internal -run '^$' -bench '^BenchmarkSchedule(Service|GRPC)$' -benchtime=1s -count=3
```

The benchmarks cover direct `Service.Schedule` calls and in-memory gRPC, using
round-robin with 1 or 32 nodes and 1, 2, 4, or 8 workers. Results are reported
as `schedule/s`. Node and connection setup and a warmup call are not timed;
any call error fails the run. The gRPC case includes serialization and handler
work, but neither case includes TCP traffic or sandbox startup.

## Run locally

Start scheduler:

```bash
make run-scheduler
```

Start gateway with the same API key configured on every AgentENV runtime node:

```bash
export AENV_API_KEY="e2b_$(openssl rand -hex 32)"
make run-gateway
```

The default local config uses `127.0.0.1:9090` for the scheduler.

The gateway and runtime nodes require the same API key for control-plane APIs.
The gateway reads `AENV_API_KEY` or `/run/secrets/api-key`. For a team API
key, it calls `GetAuthNode` to select a runtime, sends the key directly to
that runtime's `GET /internal/auth` endpoint and caches the answer for
10 seconds. The selection RPC carries no credentials. When no active node
is available, only `GetAuthNode` can fall back to a draining node with a
fresh heartbeat.

The gateway routes data-plane requests without authenticating them
because only the owning runtime has the sandbox policy needed to distinguish
public ingress, private ingress, and secure envd. Private application proxy
requests use the sandbox response's `trafficAccessToken` in the
`e2b-traffic-access-token` header; secure envd requests use `X-Access-Token`.

## Scheduler configuration

Scheduler discovery modes:

- `static` (default): use `scheduler.nodes` from config.
- `kubernetes`: watch EndpointSlices for a headless Service and build the node list from serving Pod endpoints. Terminating endpoints, or Pods matching `no_schedule_pod_selector`, are kept as lingering/no-schedule nodes; Pods matching `ignore_pod_selector` are excluded.

General config notes:

- `scheduler.report_ttl` must be a duration string such as `"30s"` in JSON config files.
- `scheduler.binding_ttl` must be a duration string such as `"30s"` in JSON config files.
- `scheduler.report_ttl` controls how long an observed node heartbeat stays healthy.
- `scheduler.binding_ttl` controls how long sandbox-to-node bindings survive without a fresh `RecordAssignment` or heartbeat roster refresh.
- `scheduler.redis_addr` selects Redis-backed sandbox binding storage when set; when empty, the scheduler uses the in-memory binding store. It accepts either `host:port` or a Redis URL such as `redis://[:password@]host:6379/db`.
- `--query-only` starts a read-only scheduler that supports only `LookupNode`; it requires `scheduler.redis_addr` and does not need node discovery config.
- `scheduler.artifact_store_capacity` controls how many distinct P2P artifact keys the in-memory artifact index keeps before LRU eviction; defaults to `1000000`.
- `scheduler.artifact_lookup_node_limit` caps the number of eligible peers returned by a P2P artifact lookup after node filtering; values `<= 0` return all matching peers.
- `SCHEDULER_BINDING_TTL=<duration>` overrides `scheduler.binding_ttl` from the environment.
- `SCHEDULER_REDIS_ADDR=<addr>` overrides `scheduler.redis_addr` from the environment.
- `SCHEDULER_ARTIFACT_STORE_CAPACITY=<count>` overrides `scheduler.artifact_store_capacity` from the environment.
- `SCHEDULER_ARTIFACT_LOOKUP_NODE_LIMIT=<count>` overrides `scheduler.artifact_lookup_node_limit` from the environment.

### Leader election (HA)

`scheduler.leader_election` enables Kubernetes Lease-based leader election (#259). Off by default; with it off, the scheduler behaves exactly as a single-writer process.

- With it on, N replicas compete for a `coordination.k8s.io/Lease`. Exactly one leader schedules and processes heartbeats; only that replica opens the scheduler gRPC listener. A connection routed to a standby during Service endpoint propagation is refused, so clients can reconnect.
- Readiness probes should target the leader-specific health service `scheduler.v1.Scheduler/leader` (`grpc_health_probe -service=scheduler.v1.Scheduler/leader`) so Service endpoints contain only the leader. All replicas serve HTTP `GET /livez` on the metrics port (default 9101), including while waiting for the lease.
- Traffic rules: node heartbeats → scheduler Service (leader only); gateway writes (`Schedule`, `RecordAssignment`) → same Service; gateway reads (`LookupNode`) → same Service, answered by the leader.
- On failover, the new leader pulls each node's admin `/nodes` snapshot (sync-node-snapshots) instead of waiting for the next heartbeat; pulls authenticate with the `X-API-Key` header set from `SCHEDULER_NODE_ADMIN_API_KEY` — pass it via env/Secret (`agentenv-auth`).
- `redis_addr` is optional but recommended: without it, failover loses routing for pre-failover sandboxes (documented degraded mode). Under election the binding TTL is floored to `lease_duration + 90s` so bindings outlive the failover budget.
- Mutually exclusive with `--query-only`. Ready-made manifests: `deploy/k8s/overlays/ha` (see its README for upgrade ordering).

#### Failover read gap (lookup continuity)

Because Service endpoints contain only the leader, `LookupNode` is served only by the leader. During failover there is a read gap: from the leader's death until the new leader's readiness flips, the Service has zero ready endpoints and lookups fail fast (connection refused). With default timings (`lease_duration=15s`) the window is roughly 15–25s (detection + election + readiness probe).

- With `redis_addr`: bindings survive — under election the binding TTL is floored to `lease_duration + 90s`, deliberately covering the worst-case failover budget (detection + endpoint propagation + one reporter reconnect backoff). Lookups resume automatically and correctly once the new leader is ready; live sandboxes are never misreported as NotFound.
- Without `redis_addr` (degraded mode): bindings die with the old leader's process, so lookups for pre-failover sandboxes keep failing after the gap until those sandboxes are recreated. New scheduling is unaffected.
- Closing the gap entirely (standbys serving reads) is deferred to a dedicated follow-up issue; this section describes the shipped behavior.

#### In-flight writes during failover

The leader gate stops new RPCs, but a handler that already entered (`RecordAssignment`, `Heartbeat` reconcile, or `UnregisterNode`) may still reach the binding store after the lease moves. Each leader acquisition and each single-writer start allocates a fresh fencing token from the binding store before readiness flips to SERVING.

A token pairs a monotonic epoch with a unique random value generated per acquisition. The in-memory store allocates and checks tokens under the same lock as writes. Redis keeps `{prefix}:epoch` as a JSON fence (`epoch`, `token`, `term`, `max_term`, plus `prev_epoch` and `prev_token` on a recovered fence) plus `{prefix}:epoch:state` as durable allocation state (`max_epoch`, `max_term` high-water mark, the installed fence `token`, current mode, mode epoch, and the `prev_epoch`/`prev_token` predecessor recorded by a recovery until the next ordinary allocation): write scripts require an installed fence whose epoch and token match the write exactly, and reject any mismatch with a distinct stale-write error before touching bindings or node reverse-index sets. Each binding also stores the epoch and election term it was written with. Because the token is unique per acquisition, a fence key lost and rebuilt from live bindings cannot reissue the same write credential even when the epoch counter repeats. If the fence key is absent, writes fail with a distinct missing-fence error instead of assuming zero.

Election allocations also carry the acquired Lease's `resourceVersion` as an ordered term (`term` records the current owner's term, `max_term` the highest term seen). The allocate script checks the caller's term atomically against the fence, the durable state, and the term recovered from bindings. A delayed allocation from an older term is rejected; when the fence key is absent, the caller must present a term strictly newer than the recovered high-water mark, so an equal term cannot reinstall itself. Single-writer mode allocates without a term, advances past any previous fence, and preserves `max_term` so switching back to HA still fences older leaders. Each allocation also observes the mode and mode epoch before its atomic script: concurrent same-mode callers that both observed an empty store are ordered by term, an opposite-mode observer is rejected, and every later mode transition (election to single-writer or back) increments the mode epoch so a pending allocator from the prior mode cannot replace the new writer's token. A retry from the same acquisition while the fence is intact returns the existing token. `NextEpoch` installs directly from the persisted `max_epoch` and `max_term` when the durable state exists; it scans existing binding records for their highest epoch and term only when the state is uninitialized, using a separate bounded recovery budget with per-command deadlines, so eviction of the companion key cannot drop the fence below live bindings and normal startup avoids a full-database scan. The installed epoch always advances past the persisted `max_epoch`, even when a delayed scan supplied a lower candidate. Records written before this change have no epoch or term fields and are read as zero or empty.

If a write finds the fence key missing or stale while the scheduler is serving, single-writer mode runs a separate recovery operation and retries the write once. Recovery atomically requires the failed token to match the generation and token durable state last installed (`max_epoch` equal to the failed epoch and the state `token` equal to the failed token, its term not below `max_term`, and mode still single-writer), so a delayed writer from before a key reset cannot reclaim the fence from another writer that owns the same epoch under a different token. When the durable state key is also gone, recovery fails closed because live bindings do not identify which writer owned the failed generation; a fresh acquisition installs a new fence above the high-water mark recovered from bindings. A recovery whose reply was lost is idempotent: the recovered fence and durable state record the failed writer as `prev_epoch`/`prev_token`, and a retry with that same failed token returns the already-installed replacement when the fence is at the next generation and records that predecessor, or restores it from durable state if the fence key was evicted before the retry; ordinary allocations clear the recorded predecessor, and any other token is rejected. Concurrent recoveries are serialized, reuse a replacement another handler already installed, and otherwise install a fresh token. An election leader instead clears leader readiness and steps down through the same stop path as an unexpected lease loss, so a fresh lease acquisition allocates a newer term and recovers the fence.

A mixed-version rolling upgrade remains ungated while an old scheduler replica still writes through its pre-fencing script. Deploy the fencing build to all scheduler writers before relying on the guarantee. Single-writer mode allocates its own fresh token, so disabling HA or restarting a standalone scheduler does not require clearing the fence and still rejects stale writes from any previous leader.

`scheduler.strategy` selects the algorithm used to pick a node from the eligible candidate list. Built-in strategies:

| Strategy | Behaviour |
|---|---|
| `round_robin` (default) | Cycles through eligible nodes in stable order |
| `random` | Picks a uniformly random eligible node |

The strategy interface receives `RichNode` values that carry the node identity (ID + endpoint) together with a `SchedulingSnapshot`: the sandbox counts, CPU, and memory counters from the node's latest heartbeat `NodeSnapshot`. It leaves out disk metrics and other report fields. Current built-in strategies ignore the snapshot, but custom strategy implementations can use it for load-aware decisions.

Requests with no sandbox affinity bypass this pipeline: when `ScheduleRequest.sandbox_agnostic` is true (the gateway sets it for `/snapshots/...` operations and for shared-catalog template, volume, and image APIs), the scheduler returns a uniformly random active (non-lingering) node directly, skipping resource filters and the placement strategy.

### Sandbox creation label affinity

Set `scheduler.affinity_label_keys` to list the sandbox metadata keys that
express a placement preference. In static discovery, set the corresponding
labels on each entry in `scheduler.nodes`.

```json
{
  "scheduler": {
    "affinity_label_keys": ["agentenv.io/pool"],
    "nodes": [
      {"id": "node-gpu", "endpoint": "http://node-gpu:8000", "labels": {"agentenv.io/pool": "gpu"}},
      {"id": "node-cpu", "endpoint": "http://node-cpu:8000", "labels": {"agentenv.io/pool": "cpu"}}
    ]
  }
}
```

By default, Kubernetes discovery uses the same `affinity_label_keys` setting. Set
`agentenv.io/pool: gpu` under the AgentENV workload's
`spec.template.metadata.labels` for GPU Pods. The scheduler reads labels from
each AgentENV Pod referenced by the discovery Service's EndpointSlices. Pod
label updates apply to subsequent scheduling decisions. The scheduler needs
Pod list/watch access in the discovery namespace, which the base deployment
already grants.

For a DaemonSet whose placement labels belong to the Kubernetes Nodes, set
`scheduler.discovery.kubernetes.affinity_label_source` to `node` (the default
is `pod`). The scheduler follows each discovered Pod's `spec.nodeName` and
reads the configured `affinity_label_keys` from that Node instead. For example:

```json
{
  "scheduler": {
    "affinity_label_keys": ["agentenv.io/pool"],
    "discovery": {
      "mode": "kubernetes",
      "kubernetes": {
        "namespace": "agentenv-system",
        "service_name": "agentenv-nodes",
        "port": 8000,
        "affinity_label_source": "node"
      }
    }
  }
}
```

Label the host with `kubectl label node <node-name> agentenv.io/pool=gpu --overwrite`.
Node label additions, changes, and removals apply to subsequent scheduling
decisions; replacement Pods automatically use their host's current labels.
This mode does not copy labels onto Pods or fall back to Pod labels when the
Node or a label is missing. Existing sandbox bindings are unaffected.
`ignore_pod_selector` and `no_schedule_pod_selector` still match Pod labels.
Node mode requires cluster-wide Node list/watch access, granted by the base
deployment's `node-affinity-rbac.yaml`. Apply the RBAC before enabling this
mode and restart the scheduler after changing its configuration. Discovery
waits for the Node cache to sync before becoming ready. Pod mode does not
watch Nodes or require those additional permissions. For replacement hosts
to retain their labels, configure the labels in the node pool or provisioning
process as well.

Include `"metadata": {"agentenv.io/pool": "gpu"}` in a create request to
`POST /sandboxes`, `POST /v2/sandboxes`, or `POST /sandboxes-cold`. The
scheduler prefers eligible nodes that match all configured keys present in
the scheduling hint, including empty string values. The configured strategy
picks within the preferred group, with independent round-robin counters
for active label combinations. By default, if no matching node is eligible,
the same strategy picks from all eligible nodes.

Set `scheduler.affinity_strict` to `true` to disable this fallback. When the
hint contains configured affinity keys but no matching node passes the existing
eligibility checks (including draining state, resource limits, and leadership
recovery), scheduling returns gRPC `Unavailable` with the message
`no eligible nodes match label affinity`; the gateway returns HTTP 503 with
the same message. The setting defaults to `false` and applies to both static
and Kubernetes discovery.

In either mode, hints containing no configured key use ordinary scheduling.
By default, the gateway retains its best-effort hint extraction, so bodies beyond
`gateway.schedule_hint_max_body_bytes` (default 64 KiB) are scheduled without
an affinity constraint, even in strict mode. Set
`gateway.schedule_hint_reject_oversized` to `true` to return HTTP 413 for these
creation requests before scheduling or forwarding instead. Routing to existing
sandboxes continues to use their recorded bindings.

Affinity is disabled when `affinity_label_keys` is omitted or empty.

### Node resource limit

`scheduler.node_resource_limit` defines per-node resource thresholds that are evaluated **before** the strategy runs. Any node whose heartbeat snapshot exceeds a configured limit is removed from the candidate list, regardless of which strategy is in use. This is a generic guard-rail that sits above the strategy layer — strategies only see nodes that already passed the resource filter.

Nodes that have not yet sent a heartbeat (no snapshot available) are always kept in the candidate list, since there are no metrics to evaluate.

All fields are optional. Omitting a field (or setting the whole block to `null`) disables that particular check.

| Field | Type | Description |
|---|---|---|
| `max_sandbox_count` | uint32 | Maximum total sandbox count |
| `max_sandbox_starting_count` | uint32 | Maximum concurrently starting sandboxes |
| `max_cpu_used_percent` | uint32 | Maximum observed CPU usage (0–100) |
| `max_cpu_allocated_percent` | uint32 | Maximum allocated-CPU-to-physical-CPU ratio; can exceed 100 when overcommit is allowed |
| `max_memory_used_percent` | uint32 | Maximum observed memory usage (0–100) |
| `max_memory_allocated_percent` | uint32 | Maximum allocated-memory-to-physical-memory ratio; can exceed 100 when overcommit is allowed |

Example:

```json
"node_resource_limit": {
  "max_sandbox_count": 50,
  "max_sandbox_starting_count": 10,
  "max_cpu_used_percent": 90,
  "max_cpu_allocated_percent": 150,
  "max_memory_used_percent": 85,
  "max_memory_allocated_percent": 150
}
```

When all nodes are filtered out, sandbox placement and build allocation requests fail with `Unavailable`; shared-catalog requests stay available on any active node.

## Gateway configuration

- `gateway.scheduler_addr` points to the primary scheduler. The gateway uses it for scheduling, assignment writes, node listing, node detail resolution, and P2P scheduler APIs.
- `gateway.query_only_scheduler_addr` optionally points to a query-only scheduler. When set, sandbox `LookupNode` routing uses this client; when unset, gateway falls back to `gateway.scheduler_addr`.
- `gateway.request_timeout` must be a duration string such as `"30s"` in JSON config files. The effective timeout must be greater than zero after environment overrides.
- `gateway.request_timeout` bounds scheduler route resolution and regular control-plane requests. Data-plane requests routed by sandbox headers or host-based sandbox domains, streaming requests, and WebSocket connections reuse the client context after routing and are not cut off by this timeout.
- `gateway.read_header_timeout` (default `10s`) closes connections that do not finish the TLS handshake, or separately the HTTP/1.x request headers, in time, and `gateway.idle_timeout` (default `120s`) closes idle keep-alive connections. Both apply to the main and metrics listeners and must be duration strings greater than zero; `GATEWAY_READ_HEADER_TIMEOUT` and `GATEWAY_IDLE_TIMEOUT` override them. There is no overall read or write timeout, so long uploads, SSE, streaming responses, and WebSocket connections are not cut off. Keep `gateway.idle_timeout` above the idle timeout of any load balancer in front of the gateway (for example `620s` behind a Google Cloud load balancer). Request header size stays bounded by the Go default `MaxHeaderBytes` (1 MiB). The scheduler metrics listener uses the same default limits.
- `gateway.forward_response_size` only limits how much of a successful `POST /sandboxes` response the gateway buffers while extracting a sandbox ID for `RecordAssignment`; it is not a global response-size cap for all proxied traffic.
- `gateway.schedule_hint_max_body_bytes` limits request buffering while extracting scheduling hints for sandbox creation. It accepts a positive integer number of bytes and defaults to `65536` (64 KiB); set it to `1048576` for 1 MiB, for example. Requests above this budget follow `schedule_hint_reject_oversized`; by default they are forwarded in full but scheduled without hint metadata, including affinity labels. Restart the gateway after changing the configuration.
- `gateway.schedule_hint_reject_oversized` selects the behavior when a sandbox creation request exceeds `schedule_hint_max_body_bytes`. Defaults to `false`: skip hint parsing and forward the complete request. Set it to `true` to return HTTP 413 without scheduling or forwarding. Bodies exactly at the limit are still parsed; requests without a known Content-Length follow the same rule. This setting does not change malformed-JSON handling. Restart the gateway after changing the configuration.
- Cluster list requests (`GET /sandboxes`, `GET /v2/sandboxes`) fan out to every scheduler node and merge results in the gateway. Direct requests to a backend node remain node-scoped.
- Cluster list requests are strict all-or-nothing by default: if any node times out, returns a non-2xx response, or cannot be reached, the gateway fails the whole list request rather than returning partial data.
- `gateway.cluster_list_node_timeout` (default `5s`) bounds each node call of a cluster list, so one node that accepts the call and never answers cannot hold the list until `gateway.request_timeout`. It must be a duration string greater than zero; `GATEWAY_CLUSTER_LIST_NODE_TIMEOUT` overrides it.
- A caller that sends the request header `x-agentenv-allow-partial: true` accepts a partial cluster list. The gateway then leaves out a node that cannot be reached, passes `gateway.cluster_list_node_timeout`, returns a 5xx response, or returns a body that does not decode. It answers `200` with the sandboxes of the other nodes and marks the response with `x-agentenv-unreachable-node-count` (the exact number of nodes left out) and `x-agentenv-unreachable-nodes` (their IDs, percent-encoded and comma-separated, at most 32). A complete list carries neither header. A node's 4xx response still fails the whole list with that status, and the list still fails with `502` when no node answers. `GET /v2/sandboxes` fans out again for every page, so every page carries its own headers, and `x-total-running` counts only the nodes that answered.
- `GET /nodes` returns scheduler-observed node snapshots (including runtime/resource counters), with optional `clusterID` filtering.
- `GET /nodes/{id}` and `GET /nodes/{id}/sandboxes` resolve the node through the scheduler with the optional `clusterID` and forward the runtime's response unchanged.
- `GATEWAY_REQUEST_TIMEOUT=<duration>` overrides `gateway.request_timeout` from the environment (for example, `1m30s`).
- `GATEWAY_QUERY_ONLY_SCHEDULER_ADDR=<addr>` overrides `gateway.query_only_scheduler_addr` from the environment.
- `gateway.sandbox_proxy_domains` enables host-based sandbox data-plane routing for `{port}-{sandboxID}.{domain}` URLs. Domains are normalized to lowercase, deduplicated, and must be valid DNS names. Sandbox IDs used in host routes must be lowercase RFC 952/1123 DNS labels, and the full `{port}-{sandboxID}` label must be at most 63 characters.
- `GATEWAY_SANDBOX_PROXY_DOMAINS=<domain>[,<domain>...]` overrides `gateway.sandbox_proxy_domains` from the environment.

Logging format defaults to `auto`:

- `auto`: console when stdout looks like an interactive terminal, otherwise JSON
- `console`: force human-readable terminal logs
- `json`: force structured logs for containers and log pipelines

Examples:

```bash
LOG_FORMAT=console make run-scheduler
LOG_FORMAT=json make run-gateway
```

## Drain a runtime node

Set `AENV_URL` to the gateway base URL and `NODE_ID` to the node ID from
`GET /nodes`. The runtime needs `observability.enabled`,
`cluster.scheduler_endpoint` and `observability.scheduler_report.enabled`.
Call the gateway with the deployment admin key or an admin team's API key.
Ordinary team keys receive `403`.
The optional `clusterID` in the JSON body must match the node's cluster UUID.

```bash
curl -fsS -X POST "$AENV_URL/nodes/$NODE_ID" \
  -H "X-API-Key: $AENV_API_KEY" -H 'Content-Type: application/json' \
  -d '{"status":"draining"}'
```

The scheduler stops new placement before asking the node to drain.
`204` confirms both steps. The runtime rejects new sandbox creation,
cold starts and forks with `503`. Already admitted requests can finish.
Existing sandboxes keep their routes and can resume. Draining does not stop the process.

Use `GET /nodes` to check the scheduler's effective status. The detail endpoint
`GET /nodes/{id}` reports live metrics and local admission while the runtime
is reachable. During a Kubernetes drain, the list can show `draining` while
the runtime still reports `ready`.

Both endpoints return `statusChangedAt` in UTC (RFC 3339). It marks when
the displayed status took effect. The runtime starts in `ready` on each
restart. Repeating a status or sending routine heartbeats preserves the
timestamp. The scheduler dates `unhealthy` from the heartbeat deadline
and recovery from the first report after that deadline.
During rolling upgrades, an older scheduler or runtime can omit the field.

Check `GET /nodes` for `sandboxCount`, `sandboxStartingCount` and
`sandboxPausedCount` before shutdown. `GET /nodes/{id}/sandboxes` lists only
running user sandboxes.

Repeat the POST with `{"status":"ready"}` to resume local admission.
The scheduler waits for the node's acknowledgement before allowing new
placement. Kubernetes termination and `no_schedule_pod_selector` still
prevent placement. Restarting the runtime clears the manual drain.

The gateway returns `409` for overlapping updates to the same node, a change
of node instance or endpoint during an update, or a conflict reported by the
runtime. Recheck the node before retrying. If the node's response is lost,
the scheduler keeps placement blocked until a fresh heartbeat
confirms the state or a retry succeeds. Repeating either status is safe.
Direct runtime requests change only local admission and rely on heartbeats
to update the scheduler. Use the gateway for coordinated changes.

## Gateway HTTPS

Gateway exposes either HTTP or HTTPS through a single listener. Omitting
`gateway.tls` keeps HTTP enabled. Enabling TLS starts only the HTTPS listener;
it does not retain an HTTP listener or redirect HTTP requests. TLS configuration
does not change gateway communication with the internal scheduler or runtime nodes.

### Enable HTTPS

Add a `tls` object under `gateway` in the existing JSON configuration. Merge one
of the following examples into your configuration, keeping other gateway settings.

**Manual certificates**

Use existing PEM certificate and private key files:

```json
{
  "gateway": {
    "https_listen_addr": ":8080",
    "tls": {
      "mode": "manual",
      "cert_file": "/run/gateway-tls/tls.crt",
      "key_file": "/run/gateway-tls/tls.key"
    }
  }
}
```

In Docker, mount certificate and private key files at the configured paths.
The certificate must cover the hostname or IP clients use. Clients
must trust the issuing CA.

**ACME with TLS-ALPN-01**

Automatically obtain and renew a certificate without DNS provider credentials:

```json
{
  "gateway": {
    "https_listen_addr": ":8080",
    "tls": {
      "mode": "acme",
      "domains": ["api.example.com"],
      "storage_dir": "/var/lib/agentenv/tls",
      "challenge": "tls-alpn-01"
    }
  }
}
```

Replace `api.example.com` with a hostname resolving to your gateway, or a public
IP you control. Wildcards are not supported with this challenge. Public TCP port
443 must reach this HTTPS listener; for Docker, publish `443:8080` in addition to
or instead of `8000:8080`. Persist `storage_dir` and make it writable by gateway.

**ACME with DNS-01**

Use Cloudflare DNS validation to obtain certificates for the gateway hostname and
a wildcard sandbox hostname:

```json
{
  "gateway": {
    "http_listen_addr": ":8080",
    "https_listen_addr": ":8080",
    "tls": {
      "mode": "acme",
      "domains": ["api.example.com", "*.sandbox.example.com"],
      "storage_dir": "/var/lib/agentenv/tls",
      "challenge": "dns-01",
      "dns_provider": "cloudflare",
      "dns_config": {"api_token": "<Cloudflare API token>"}
    }
  }
}
```

Replace `api.example.com` with your gateway hostname. Remove
`*.sandbox.example.com` if you do not need wildcard sandbox access.

### Configuration fields

Listener addresses belong to `gateway`; all other fields below belong to
`gateway.tls`.

| Field | Purpose | Requirements, accepted values, and defaults |
| --- | --- | --- |
| `gateway.http_listen_addr` | HTTP listener address in `host:port` format. For example, `:8080` listens on all interfaces on port 8080. | Optional; defaults to `:8080`. Used only when TLS is `off`. Overridden by `GATEWAY_HTTP_LISTEN_ADDR`. |
| `gateway.https_listen_addr` | HTTPS listener address. In a container, this is the container address, not the published host port. | Optional; defaults to `:8080`. Used in `manual` and `acme` modes. Overridden by `GATEWAY_HTTPS_LISTEN_ADDR`. |
| `mode` | Enables TLS and selects the certificate source. | Accepts `off` (default; HTTP only), `manual` (HTTPS with existing certificate and key files), or `acme` (HTTPS with CertMagic generating private keys, requesting certificates from a CA, and renewing them automatically). |
| `cert_file` | Path to a PEM server certificate chain file. | Required in `manual` mode; no default. Must be readable by the gateway process. In containers, use the mounted path. Unused in `acme` mode. |
| `key_file` | Path to the PEM private key matching the server certificate. | Required in `manual` mode; no default. Must be readable by the gateway process. Unused in `acme` mode. |
| `domains` | Names for which to obtain and maintain certificates, such as `["api.example.com"]`. Each entry is a DNS name, a wildcard such as `*.sandbox.example.com`, or a public IP address, without a scheme, port, or path. | Required and nonempty in `acme` mode. Supports multiple DNS names and currently at most one public IP. Wildcards require `dns-01`; IPs require `tls-alpn-01`, so they cannot be combined in one configuration. Private, loopback, and special-purpose IPs are rejected for ACME. Not needed in `manual` mode: the supplied certificate determines the covered names and IPs. |
| `storage_dir` | Directory for CertMagic certificates, private keys, and ACME account data. | Required in `acme` mode; no default. Must be writable and persisted across container recreation. Compose mounts a persistent volume at `/var/lib/agentenv/tls`, but you must still set this field to that path. Unused in `manual` mode. |
| `email` | Contact email supplied to the ACME CA. | Optional in `acme` mode; no email is supplied by default. Not required to enable HTTPS. |
| `ca` | ACME directory URL of the certificate issuer, not a local CA certificate file path. | Optional in `acme` mode; defaults to Let's Encrypt production. A custom value must be an HTTPS URL, and the service must support the requested identifiers and challenge. A test CA directory URL may be used, but its certificates are generally not trusted by clients by default. |
| `challenge` | Method used by the CA to verify control of a domain or IP. | Optional in `acme` mode; defaults to `tls-alpn-01`. Accepts only `tls-alpn-01` or `dns-01`. The former requires public TCP port 443 to reach the gateway HTTPS listener. The latter validates DNS TXT records, supports wildcards and domain deployments without public port 443, and cannot validate IPs. `http-01` is not enabled. |
| `dns_provider` | DNS service provider used for validation. | Required when `challenge=dns-01`. Supports `cloudflare`, `alidns`, `tencentcloud`, and `route53`. Must be omitted or empty for `tls-alpn-01`. |
| `dns_config` | Provider-native JSON object containing credentials and optional settings. | Required when `challenge=dns-01`; see examples below. Use `{}` for Route 53 with AWS SDK credentials supplied outside JSON. Must be omitted for `tls-alpn-01`. Unknown fields and incorrect types are rejected at startup. The whole object is omitted from JSON configuration dumps. |

In `manual` mode, certificate and key files are loaded at startup. There is no
automatic renewal or file reload; restart gateway after replacing them. The
certificate itself determines its validity period and covered names or IPs.

At minimum, `acme` mode requires `mode`, `domains`, and `storage_dir`. Using
`dns-01` additionally requires `challenge`, `dns_provider`, and `dns_config`.

DNS now supports four providers:

| `dns_provider` | `dns_config` | Credentials and optional settings |
| --- | --- | --- |
| `cloudflare` | `{"api_token":"<token>"}` | Requires `api_token`; optionally accepts a separate `zone_token`. |
| `alidns` | `{"access_key_id":"<id>","access_key_secret":"<secret>"}` | Requires both keys; optionally accepts `security_token` for temporary credentials and `region_id`. |
| `tencentcloud` | `{"SecretId":"<id>","SecretKey":"<secret>"}` | Requires both keys; optionally accepts `SessionToken` and `Region`. These names follow the provider's Go fields; `secret_id` and `secret_key` are not accepted. |
| `route53` | `{"access_key_id":"<id>","secret_access_key":"<secret>","region":"us-east-1"}` | Supply both static keys or omit both to use the AWS SDK credential chain (environment, shared profiles, or instance roles). Optional fields include `session_token`, `profile`, and `region`. |

`domains` controls certificate issuance; `gateway.sandbox_proxy_domains` controls
sandbox request routing. Neither setting populates or replaces the other. For
example, wildcard sandbox access requires `*.sandbox.example.com` in `domains`
and `sandbox.example.com` in `sandbox_proxy_domains`.

Clients may use a nonstandard HTTPS port, such as `https://api.example.com:8000`.
However, the CA still connects to public port 443 for `tls-alpn-01` issuance and
renewal; exposing only port 8000 does not satisfy this challenge. Domain deployments
can use `dns-01` instead, while public IP deployments still require forwarding
public port 443 to the HTTPS listener.

## Deploy with Docker Compose

From **repository root**, start gateway + scheduler + two backend nodes:

```bash
# Run scripts/docker-setup.sh first for host prerequisites.
make deploy-up
```

Optional host-based sandbox data-plane routing:

```bash
SANDBOX_PROXY_DOMAINS=sandbox.example.com \
make deploy-up
```

Repository deployment helpers also accept `SANDBOX_PROXY_DOMAINS=<domain>[,<domain>...]`
and pass it to both gateway and runtime node processes.

Check status / logs / teardown:

```bash
make deploy-ps
make deploy-logs
make deploy-down
```

Container deployments use `deploy/docker/config/default.json`, where scheduler service-discovery and backend node endpoints are set for the Docker network.

The compose stack also wires each runtime node for scheduler heartbeat reporting:

- `AENV_NODE_ID` is set per runtime container (`node-a`, `node-b`).
- `AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED=true` enables heartbeat reporting.
- `AENV_OBSERVABILITY_SCHEDULER_ENDPOINT` points runtime nodes at `http://scheduler:9090`.
- `SANDBOX_PROXY_DOMAINS`, when set, is passed through as both `GATEWAY_SANDBOX_PROXY_DOMAINS` and `AENV_SANDBOX_PROXY_DOMAINS`.

## Deploy on Kubernetes

From the repository root:

```bash
make k8s-render
make k8s-apply
```

Optional host-based sandbox data-plane routing:

```bash
SANDBOX_PROXY_DOMAINS=sandbox.example.com make k8s-apply
```

The default overlay is `deploy/k8s/overlays/default`.
The make targets materialize a temporary Kustomize build context so Kubernetes runtime nodes always consume the repository's single AgentENV runtime config source: `config/default.toml`.

The DaemonSet injects scheduler-report identity and endpoint wiring for runtime nodes:

- `AENV_NODE_ID` comes from Pod metadata name.
- `AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED=true` enables heartbeat reporting.
- `AENV_OBSERVABILITY_SCHEDULER_ENDPOINT` is set to `http://agentenv-scheduler:9090`.
- `AENV_SANDBOX_PROXY_DOMAINS` comes from the shared sandbox proxy ConfigMap.

Shared Kubernetes helpers:

```bash
make k8s-build
make k8s-redeploy
```

For single-machine development, `make k8s-apply-dev` uses the `local-dev`
overlay and mounts the repository `env/` directory directly into the AgentENV
DaemonSet at `/workspace/env`. This avoids copying runtime assets into `/var/lib/agentenv/env`.

For local k3s-style development, use:

```bash
make k8s-load-dev
make k8s-refresh-dev
```

`k8s-load-dev` imports the locally built images into k3s/containerd, while
`k8s-refresh-dev` runs build, load, and rollout restart together.

Deployment model:

- `gateway`: Deployment + ClusterIP Service
- `scheduler`: single-replica Deployment + ClusterIP Service
- `agentenv-node`: privileged DaemonSet with `/dev/kvm` and hostPath `/var/lib/agentenv`
- `agentenv-nodes`: headless Service used by scheduler EndpointSlice discovery

Kubernetes config keys:

- `scheduler.discovery.mode`
- `scheduler.discovery.kubernetes.namespace`
- `scheduler.discovery.kubernetes.service_name`
- `scheduler.discovery.kubernetes.port`
- `scheduler.discovery.kubernetes.scheme` (defaults to `http`)
- `scheduler.discovery.kubernetes.affinity_label_source` (`pod` by default, or `node` to follow the host's labels)
- `scheduler.discovery.kubernetes.ignore_pod_selector` (optional Kubernetes label selector; matching Pods are excluded from discovery)
- `scheduler.discovery.kubernetes.no_schedule_pod_selector` (optional Kubernetes label selector; matching Pods are kept as lingering/no-schedule nodes)

Kubernetes endpoint address handling:

- Scheduler only accepts EndpointSlice addresses that parse as valid IPs.
- Both IPv4 and IPv6 endpoint addresses are supported.
- IPv6 endpoints are emitted using bracketed host:port form (for example, `http://[2001:db8::10]:8000`).

Operational notes:

- The scheduler uses in-cluster Kubernetes config and watches EndpointSlices plus Pods for service discovery. Node label affinity also watches Nodes when affinity keys are configured.
- Only serving, non-terminating DaemonSet Pods are schedulable. Use `no_schedule_pod_selector` for drain/no-new-work labels and `ignore_pod_selector` for Pods that should be completely hidden from discovery.
- For the default `memory` binding store, `scheduler` should stay single-replica because sandbox bindings are process-local.
- For high availability, run one primary scheduler with `scheduler.redis_addr` set and multiple query-only scheduler replicas started with `--query-only` against the same Redis. Point gateways at the primary with `gateway.scheduler_addr` and at the query-only service with `gateway.query_only_scheduler_addr`. The primary writes sandbox bindings to Redis while query-only replicas continue to serve data-plane `LookupNode` during primary restarts or upgrades. This HA mode is intentionally data-plane only: requests that proxy to existing sandboxes can keep routing, but control-plane operations that need the primary scheduler, such as creating new sandboxes, scheduling, assignment writes, node listing, node detail resolution, and P2P scheduler APIs, still fail while the primary scheduler is unavailable. Artifact store state is still in-memory and is not covered by this HA mode.
- The gateway is intentionally left as ClusterIP by default; attach an Ingress or LoadBalancer based on your environment.

## gRPC API

Proto contract: api/proto/scheduler.proto

Methods:

- Schedule
- GetAuthNode
- ListNodes
- LookupNode
- RecordAssignment
- Heartbeat
- ListObservedNodes
- ReportSandboxEvent
- GetNode
- SetNodeStatus
- UnregisterNode
