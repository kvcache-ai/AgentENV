# Unified SQL Metadata Catalog

`agentenv-metadata` stores durable catalog metadata in SQLite or PostgreSQL:
the resource tables `snapshots`, `volumes`, `images`, and
`build_jobs`; the layer substrate `layers`, `layer_heads`, and `gc_pins`; and
the tenancy tables `teams` and `team_api_keys`. Snapshots,
volumes, images, image tags, and build jobs belong to a team; layers stay
global and content-addressed, so teams that publish the same image each own
their `images` rows and share its layers. An `images` row is one image of one
team with at most one tag, so an image with several tags has a row for each.
Runtime nodes and admin commands call the same service either in-process or
over HTTP (`server metadata serve`).

The artifact repository stores only immutable blobs (`snapshot.json`,
`vm_state.bin`, `memory-startup.pack`, build logs, and `managed-layers/`).
Resource publication updates the layer DAG and `layer_heads` transactionally;
retirement releases aliases while `gc_pins` protects active readers until GC
reclaims unreferenced leaf layers wave by wave under a single-leader lock.

## Configuration & Operations

Configure `[database].url` (`AENV_DATABASE_URL`) as `sqlite://...` (default),
`postgresql://...`, or `http://...`. See
[Snapshot Metadata & Multi-Node Storage](../../docs/src/deployment/snapshot-metadata.md)
for cluster topologies, `server db migrate|status|check`, `server snapshot gc`,
and pre-0.3.0 offline `server snapshot import`.

To run a standalone HTTP metadata service (loopback default, no TLS; clients
must send the deployment's admin API key, resolved like a node's `AENV_API_KEY`):

```sh
server db migrate --database-url sqlite:///var/lib/aenv/metadata.sqlite3
server metadata serve --database-url sqlite:///var/lib/aenv/metadata.sqlite3 --listen 127.0.0.1:9230
```

## Testing

Runs against SQLite by default, and also against PostgreSQL when
`AENV_TEST_DATABASE_URL` points to an empty disposable database. The
PostgreSQL migration-upgrade test also needs the `CREATEDB` privilege:

```sh
cargo test -p agentenv-metadata
```
