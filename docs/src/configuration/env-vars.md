# Environment Variables

## Deployment Helpers

These variables are consumed by the repository's Docker Compose and Kubernetes helpers, then passed to the server or gateway-specific variables listed below.

| Variable | Default | Description |
|----------|---------|-------------|
| `SANDBOX_PROXY_DOMAINS` | empty | Comma-separated DNS domains for host-based sandbox data-plane URLs. In multi-node deployments this single value is applied to both gateway routing and runtime sandbox response metadata. |
| `K8S_OVERLAY` | `default` | Kubernetes Kustomize overlay selected by `deploy/k8s/run.sh`: `default` (external PostgreSQL), `ha` (HA scheduler + external PostgreSQL), `postgres` (in-cluster PostgreSQL StatefulSet), `metadata` (in-cluster PostgreSQL + standalone `server metadata serve` Deployment), or `local-dev` (single-node SQLite). |
| `AENV_POSTGRES_PASSWORD` | generated and persisted in `Secret/agentenv-database` | Optional PostgreSQL password for Kubernetes `postgres` and `metadata` overlays. Once initialized, `deploy/k8s/run.sh` reuses the existing Secret and refuses conflicting passwords. |

## Server

| Variable | Default | Description |
|----------|---------|-------------|
| `AENV_API_KEY` | generated under `$AENV_HOME/secrets/api-key` | Optional API-key override. Runtime nodes also check `/run/secrets/api-key` before creating a managed key. Use one shared value or secret in multi-node deployments. |
| `API_ADDR` | `0.0.0.0:8000` | Address and port the API server listens on |
| `AENV_CONFIG_PATH` | `config/default.toml` | Path to the TOML configuration file |
| `AENV_LOG_FORMAT` | `compact` | Server log output format: `compact`, `pretty`, or `json` |
| `AENV_LOG_SPAN_EVENTS` | `off` | Tracing span lifecycle events to emit: `off`, `new`, `enter`, `exit`, `close`, `active`, or `full` |
| `AENV_NODE_ID` | hostname-derived | Override the runtime node identifier used in observability/admin snapshots |
| `AENV_CLUSTER_ID` | nil UUID | Override the cluster UUID used for P2P peer discovery and scheduler grouping |
| `AENV_SERVICE_INSTANCE_ID` | random UUIDv7 | Override the per-process service instance UUID included in heartbeats |
| `AENV_OBSERVABILITY_SCHEDULER_REPORT_ENABLED` | from config | Enable scheduler heartbeat reporting |
| `AENV_OBSERVABILITY_SCHEDULER_ENDPOINT` | unset | Override scheduler heartbeat reporting endpoint |
| `AENV_OBSERVABILITY_REPORT_INTERVAL_SECS` | `5` | Override heartbeat reporting interval in seconds |
| `AENV_CUSTOM_EXTENSION_URL` | unset | Override `[custom_extension].url`, the HTTP base URL of the custom extension service |
| `AENV_SANDBOX_ACCESS_TOKEN_HASH_SEED` | auto-generated under `$AENV_HOME/secrets` | Optional runtime override for the secret used to derive sandbox envd and traffic access tokens. Configure the same value on every runtime node in clustered deployments. |
| `AENV_SANDBOX_PROXY_DOMAINS` | from config | Comma-separated DNS domains that enable server-side host-based sandbox proxy URLs like `{port}-{sandboxID}.{domain}` and populate the sandbox response `domain` field. Empty or unset keeps `[sandbox_proxy].domains`. |
| `AENV_NETWORK_GUEST_DNS_SERVER` | `auto` | Override `[network].guest_dns_server`: `auto` discovers a permitted node resolver, or set an IPv4 address to advertise it to every guest. |
| `AENV_HOME_PATH` | `/var/lib/aenv` | Override the base directory from which AgentENV derives local state, caches, logs, generated configs, and downloaded dependencies. Component-specific path settings remain available as advanced overrides. |
| `AENV_RUNTIME_PATH` | `/run/aenv` | Override the transient runtime directory used for network namespace mount points and the default ublk daemon socket. |
| `AENV_DEPS_PATH` | `$AENV_HOME/deps` | Override root directory for auto-downloaded runtime assets (Firecracker, kernel, tools drive). |
| `AENV_VIRTUALIZATION_MODE` | `kvm` | Select the node virtualization mode. Leave unset for normal installations; set to `pvm` only when following the [PVM Deployment](../deployment/pvm.md) guide. |
| `AENV_SNAPSHOT_LOCAL_ROOT` | `$AENV_HOME/snapshots` | Override the snapshot manager's node-local artifact/cache root |
| `AENV_SNAPSHOT_MAX_LOCAL_ARTIFACT_BYTES` | unset | Node-wide retained snapshot artifact admission limit, excluding cache |
| `AENV_SNAPSHOT_GC_ENABLED` | `false` | Enable periodic background snapshot/layer garbage collection on processes hosting an embedded metadata server |
| `AENV_SNAPSHOT_GC_INTERVAL_SECS` | `300` | Seconds between background snapshot GC sweeps |
| `AENV_SNAPSHOT_GC_BATCH_LIMIT` | `64` | Maximum retired snapshots / released heads processed per background GC sweep |
| `AENV_SNAPSHOT_STORE` | `$AENV_HOME/snapshot-store` | Override the posix_fs snapshot repository root directory |
| `AENV_DATABASE_URL` | `sqlite://$AENV_HOME/metadata.sqlite3` | Metadata catalog target URL: `sqlite://<path>` (single-node default), `postgres://...` / `postgresql://...` (multi-node direct PostgreSQL), or `http://...` / `https://...` (standalone `server metadata serve` endpoint). |
| `AENV_UBLK_DAEMON_BINARY_PATH` | `$AENV_HOME/ublk/uvm-ublk-daemon` | Override path to the `uvm-ublk-daemon` binary |
| `AENV_UBLK_DAEMON_METRICS_LISTEN_ADDR` | `0.0.0.0:9103` | Override ublk daemon Prometheus metrics listen address; empty string disables it |
| `AENV_FORCE_SYSCTL_TUNING` | unset | Set to `1` to force sysctl tuning in a privileged container with writable host sysctls. Normally skipped automatically inside containers. |
| `AENV_FIRECRACKER_FREE_PAGE_REPORTING` | `true` | Set `firecracker.free_page_reporting` for new cold boots on this worker. |
| `AENV_FIRECRACKER_WORK_DIR` | `$AENV_HOME/firecracker-work` | Override the parent directory for per-sandbox Firecracker work directories. |
| `AENV_FIRECRACKER_SERIAL_DIR` | `$AENV_HOME/logs/serial` | Override the directory for persistent Firecracker serial output. Files are grouped under `{serial_dir}/{sandbox_id}/`. |
| `AENV_QEMU_WORK_DIR` | `$AENV_HOME/qemu-work` | Override the parent directory for per-sandbox QEMU work directories. |
| `AENV_QEMU_SERIAL_DIR` | `$AENV_HOME/logs/serial` | Override the directory for persistent QEMU logs. Files are grouped under `{serial_dir}/{sandbox_id}/`. |
| `AENV_PERSISTED_SANDBOX_STORE_PATH` | `$AENV_HOME/sandboxes` | Override the directory where paused sandbox state is persisted across server restarts. |
| `AENV_DASHBOARD_GATEWAY_URL` | unset | Trusted gateway HTTP(S) origin for dashboard API requests and guest streams. Defaults to the local listener. Compose and the Kubernetes DaemonSet set this to their internal gateway service. |
| `AENV_SERVICE_LOG_FILES` | unset | Comma-separated `name=/path/to/file` log files shown in the dashboard's administrator-only **AENV logs** view alongside the node's in-process log buffer. Paths must be readable inside the node container or pod. |

## E2B SDK / CLI

These variables configure the E2B SDK and CLI to point at an AgentENV server. Values depend on your deployment mode.

| Variable | Description |
|----------|-------------|
| `E2B_API_URL` | AgentENV server API base URL |
| `E2B_SANDBOX_URL` | Sandbox proxy URL (for WebSocket and process interaction) |
| `E2B_API_KEY` | Set to the deployment's `AENV_API_KEY` |

### Values by Deployment Mode

**Manual compile (single node)**:

```bash
export E2B_API_URL=http://127.0.0.1:8000
export E2B_SANDBOX_URL=${E2B_API_URL}
export E2B_API_KEY=${AENV_API_KEY}
```

**Docker Compose / Kubernetes (multi-node)**:

```bash
export E2B_API_URL=http://127.0.0.1:8080
export E2B_SANDBOX_URL=${E2B_API_URL}
export E2B_API_KEY=${AENV_API_KEY}
```

> In both modes, sandbox data-plane requests can use routing headers with
> `E2B_SANDBOX_URL=${E2B_API_URL}`. The explicit `/proxy` prefix
> (`${E2B_API_URL}/proxy`) is still accepted for back-compat.

See [API Authentication](../concepts/authentication/api-authentication.md) for key generation and storage.

## Gateway and Scheduler

These variables apply to both the gateway and scheduler processes.

| Variable | Default | Description |
|----------|---------|-------------|
| `AENV_SERVICE_LOG_FILE` | unset | Optional JSON log mirror for the gateway or scheduler. Use a separate file per process. Rotates at 2 MiB with one backup. |
| `LOG_LEVEL` | `info` | Log level: `debug`, `info`, `warn`, or `error` |
| `LOG_FORMAT` | `auto` | Log output format: `auto`, `console`, or `json` |

## Gateway

| Variable | Default | Description |
|----------|---------|-------------|
| `AENV_API_KEY` | unset | Shared single-tenant API key. The gateway uses the environment value when set, otherwise it reads `/run/secrets/api-key`. |
| `GATEWAY_HTTP_LISTEN_ADDR` | `:8080` | HTTP listen address |
| `GATEWAY_METRICS_LISTEN_ADDR` | `:9102` | Prometheus metrics listen address |
| `GATEWAY_SCHEDULER_ADDR` | `127.0.0.1:9090` | Scheduler gRPC address for routing and node lookup |
| `GATEWAY_QUERY_ONLY_SCHEDULER_ADDR` | unset | Optional secondary scheduler gRPC address used only for sandbox data-plane `LookupNode` queries. When set, creation and control-plane calls still go to `GATEWAY_SCHEDULER_ADDR`. |
| `GATEWAY_REQUEST_TIMEOUT` | `30s` | Override `gateway.request_timeout` with a positive duration such as `1m30s`. `0s` does not disable routing deadlines. |
| `GATEWAY_READ_HEADER_TIMEOUT` | `10s` | Override `gateway.read_header_timeout`: time allowed for the TLS handshake and, separately, for HTTP/1.x request headers |
| `GATEWAY_IDLE_TIMEOUT` | `120s` | Override `gateway.idle_timeout`: time an idle keep-alive connection stays open |
| `GATEWAY_CLUSTER_LIST_NODE_TIMEOUT` | `5s` | Override `gateway.cluster_list_node_timeout`: time each node has to answer a cluster sandbox list |
| `GATEWAY_SANDBOX_PROXY_DOMAINS` | from config | Comma-separated DNS domains that enable gateway host-based sandbox proxy URLs like `{port}-{sandboxID}.{domain}`. Empty or unset keeps `gateway.sandbox_proxy_domains`. |
| `GATEWAY_DEBUG_MODE` | `false` | Enable gateway debug mode |

## Scheduler

| Variable | Default | Description |
|----------|---------|-------------|
| `SCHEDULER_GRPC_LISTEN_ADDR` | `:9090` | gRPC listen address |
| `SCHEDULER_METRICS_LISTEN_ADDR` | `:9101` | HTTP listen address for Prometheus metrics and `GET /livez` liveness checks |
| `SCHEDULER_STRATEGY` | `round_robin` | Node selection strategy for new sandboxes: `round_robin` or `random` |
| `SCHEDULER_REDIS_ADDR` | unset | Redis address for persistent sandbox-to-node bindings (for example, `redis:6379`). Unset = in-memory bindings, lost on scheduler restart. |
| `SCHEDULER_BINDING_TTL` | `30s` | How long a sandbox-to-node binding is kept without a confirming heartbeat. Accepts Go duration strings (for example, `1m`). |
| `SCHEDULER_ARTIFACT_STORE_CAPACITY` | `1000000` | Maximum number of P2P artifact entries held in the scheduler's in-memory index |
| `SCHEDULER_ARTIFACT_LOOKUP_NODE_LIMIT` | `0` | Maximum number of nodes checked per P2P artifact lookup. `0` means no limit. |
