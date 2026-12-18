# Snapshot Metadata & Multi-Node Storage

Starting in v0.3.0, durable catalog metadata lives in SQL (`snapshots`, `volumes`,
`images`, `image_tags`, `build_jobs`, `layers`, `layer_heads`, `gc_pins`, and the
[team](../concepts/teams.md) tables `teams`, `team_api_keys`, and `team_images`), while
the artifact repository stores immutable blobs (`snapshot.json`, `vm_state.bin`,
`memory-startup.pack`, build logs, and `managed-layers/`).

Multi-node clusters must share **both** one metadata database (PostgreSQL or
`server metadata serve`) and one artifact repository (shared POSIX or the same
OSS bucket/prefix). Local SQLite is single-node only.

## Deployment Modes

Set `[database].url` in `config/default.toml` or `AENV_DATABASE_URL`; the URL
scheme selects the topology:

| Topology | `database.url` / `AENV_DATABASE_URL` | Migration owner | Typical use |
| --- | --- | --- | --- |
| **Single-node SQLite (default)** | `sqlite://$AENV_HOME/metadata.sqlite3` (or unset) | Auto-migrates on startup | Single-host installs, `local-dev` overlay |
| **Direct PostgreSQL (recommended multi-node)** | `postgresql://...` or `postgres://...` | Explicit `server db migrate` | Docker Compose, K8s `default` / `ha` / `postgres` |
| **Standalone Metadata service** | Nodes: `http://agentenv-metadata:9230`; service: `postgresql://...` | Explicit `server db migrate` | Centralized DB credentials/pooling (`metadata` overlay) |

- **Docker Compose** (`deploy/docker-compose.yml`): runs `postgres:17.4`, executes
  `server db migrate` before starting `agentenv-a` / `agentenv-b`, shares
  `agentenv-snapshot-store`, and sets `AENV_SNAPSHOT_GC_ENABLED=true`.
- **Kubernetes**:
  - `default` / `ha`: pass `AENV_DATABASE_URL="postgresql://..." make k8s-apply`
    on first apply (later applies reuse `Secret/agentenv-database`); initContainers
    run `/server db migrate`.
  - `K8S_OVERLAY=postgres`: deploys in-cluster `postgres:17.4` (`10Gi` PVC).
  - `K8S_OVERLAY=metadata`: adds `Deployment/agentenv-metadata` (`server metadata serve`)
    on `agentenv-metadata:9230` (plain HTTP authenticated with the admin API key
    from `Secret/agentenv-auth`; keep it cluster-internal; mount
    the shared POSIX store if running POSIX GC through it).
  - `K8S_OVERLAY=local-dev`: single-node SQLite for local k3s development.

## Schema Migrations vs. Legacy Repository Import

### 1. Database Schema Migrations (DDL)

Nodes connected to PostgreSQL or a remote metadata service never run DDL on
startup. Apply and verify forward migrations explicitly:

```bash
server db migrate
server db check
```

For bare-metal systemd SQLite installs, run admin commands as the `aenv` user
(e.g. `sudo -u aenv AENV_CONFIG_PATH=/var/lib/aenv/config/config.toml server db migrate`).

### 2. Legacy Repository Import (Pre-0.3.0 Upgrade)

v0.3.0 nodes do not read pre-0.3.0 file-catalog documents or legacy
`persisted-sandboxes/` state. Before upgrading existing `v0.2.x` deployments:

1. **Drain paused sandboxes** on old nodes (resume, delete, or snapshot them) and
   stop old writers.
2. **Apply schema migrations** (`server db migrate`).
3. **Import legacy repository data offline** before starting upgraded nodes:

```bash
# Validate legacy documents, managed layers, and SQL state without writing
server snapshot import --all --dry-run

# Import snapshots, ready templates, volumes, published images, tags, and imageOnly builds
server snapshot import --all --skip-local

# Or import specific Distributed snapshot IDs (positional args or stdin)
server snapshot import <snapshot-id>...
```

The import does not download or re-hash layer data. For each referenced managed
layer it checks that the blob exists with the recorded size and reads only its
sealed OverlayBD trailer to confirm the layer UUID, so corruption that keeps the
size and trailer intact is not detected. Progress is printed to stderr and the
JSON report to stdout. Re-running the import is safe: already
imported resources are reported as `reused`. `--concurrency` (default 32) sets how
many resources each stage processes at once; raising it helps when object-storage
latency dominates, while SQL work stays bounded by the database connection pool.

Imported resources keep `managed-layers/` deduplication and register `layer_heads`
so GC protects shared layers across all resource types.

## Garbage Collection & Pin Reconciliation

- SQL `gc_pins` protects retired snapshots and managed layers still used by
  running or paused sandboxes; node-local `<snapshot.local_root>/pins.db/`
  reconciles orphaned pins after restarts.
- Run manually via `server snapshot gc --limit 64`, or enable the built-in loop
  with `[snapshot.gc] enabled = true` (`AENV_SNAPSHOT_GC_ENABLED=true`) on
  embedded metadata processes (single-node `server`, direct PostgreSQL nodes, or
  `server metadata serve`).
