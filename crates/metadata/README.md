# Unified SQL Metadata Catalog

`agentenv-metadata` is the sole metadata catalog in SQLite or PostgreSQL for
snapshots, ready templates, template build jobs, persistent volumes, published
images, image tags, shared managed layers, and GC pins. Runtime nodes and
operator commands talk to the same service either in-process or over HTTP
(`server metadata serve`).

The SQL schema consists of eight tables: `snapshots`, `volumes`, `images`,
`image_tags`, `build_jobs`, `layers`, `layer_heads`, and `gc_pins`. The artifact
repository stores immutable blobs (`snapshot.json`, `vm_state.bin`, optional
`memory-startup.pack`, build logs, and content-addressed layers under
`managed-layers/`). Local snapshots retain runnable files on their owner node,
which retires its previous Local entries when starting with a fresh runtime.

Snapshot publication, promotion, volume creation/updates, and image publication
register the managed layer graph and resource heads in one transaction.
Retirement marks the SQL identity retired and releases its alias so another
snapshot can reuse the alias while pinned readers continue using existing
artifacts.

## Configure

Embedded SQLite (`sqlite://$AENV_HOME/metadata.sqlite3`) is the single-node
default; the node initializes its schema on startup. Use one shared PostgreSQL
database (`postgresql://...`) or standalone HTTP metadata service (`http://...`)
in `[database].url` (`AENV_DATABASE_URL`) for all nodes sharing a repository.

For direct PostgreSQL deployments, run `server db migrate` before starting
runtime nodes, with `AENV_DATABASE_URL=postgresql://...` (or `--database-url`).

Upgrading from a pre-0.3.0 file-catalog deployment is an offline cutover: drain
(resume or delete) pre-0.3.0 paused sandboxes before stopping old nodes, apply
schema migrations, then run `server snapshot import --all --dry-run` followed by
`server snapshot import --all` (with `--skip-local` if old Local records remain)
before starting upgraded nodes. Runtime nodes never read un-imported legacy
repository documents or legacy paused-sandbox formats.

To run a separate metadata process, migrate its database, start the service,
and set `AENV_DATABASE_URL=http://127.0.0.1:9230` on clients that can reach it:

```sh
server db migrate --database-url sqlite:///var/lib/aenv/metadata.sqlite3
server metadata serve --database-url sqlite:///var/lib/aenv/metadata.sqlite3 --listen 127.0.0.1:9230
```

HTTP RPC defaults to loopback and is intended for trusted networks. The
`server db status` and `server db check` commands inspect applied migrations
without creating or mutating the database. Once deployed, keep applied
migrations immutable and add forward-only migration files.

## Layer Retention and Garbage Collection

The catalog records managed layer UUIDs, their managed predecessors, and every
live resource's chain tips in `layers` and `layer_heads`. External registry
layers keep their original URLs. All managed rootfs, memory, attached-drive,
volume, and published-image layers live under `managed-layers/`.

The Metadata process owns the complete collection pass. Run
`server snapshot gc --limit 64` with the node's metadata connection settings to
reap retired unpinned Distributed snapshots and delete unreferenced managed
layer leaves wave by wave under a single-leader lock. Over HTTP, the client
sends the limit and `server metadata serve` uses its own repository
configuration (`--config PATH` or `AENV_CONFIG_PATH`). Database administration
commands do not require a repository configuration.

Use `server snapshot import --all [--dry-run] [--skip-local]` to audit and
import all pre-0.3.0 snapshots, templates, volumes, published images, image
tags, and `imageOnly` build jobs, or `server snapshot import <snapshot-id>...`
(or stdin) for selected Distributed snapshots.

## Test

The integration suite runs against SQLite by default and runs the same contract
against PostgreSQL when `AENV_TEST_DATABASE_URL` points to an empty disposable
database:

```sh
cargo test -p agentenv-metadata
```
