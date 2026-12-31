# Manage Snapshots

This page provides the basic commands for managing a snapshot.

## Get a Snapshot

Retrieve information about one snapshot by ID or alias with the HTTP API:

```bash
curl -H 'X-API-Key: test-key' \
  http://127.0.0.1:8000/snapshots/<snapshot-id-or-alias>
```

## List Snapshots

```bash
aenv snapshot list
aenv snapshot list --sandbox-id <sandbox-id>
```

`aenv snapshot ls` is an alias for `aenv snapshot list`.

| Option | Default | Description |
| --- | --- | --- |
| `--sandbox-id <sandbox-id>` | All snapshots | Shows only snapshots created from the specified sandbox, including after that sandbox is deleted. |
| `--output <table\|json>` | Table in an interactive terminal; JSON when redirected | Selects the output format. |

## Delete a Snapshot

Delete a sandbox snapshot by ID or alias with the HTTP API:

```bash
curl -X DELETE -H 'X-API-Key: test-key' \
  http://127.0.0.1:8000/snapshots/<snapshot-id-or-alias>
```

Success returns `204`. Missing snapshots, already deleted snapshots, and
template builds return `404`; delete template builds through the template API.

The template delete command also accepts a snapshot ID or alias.

```bash
aenv template delete <snapshot-id-or-name>
```

## Collect and Migrate Stored Snapshots

Use `server snapshot` with the Node's metadata and repository configuration:

```bash
server snapshot gc --limit 64
server snapshot import --all --dry-run
server snapshot import --all --skip-local
```

Deleting a snapshot retires it in SQL and releases its alias. Background GC is
enabled by default and automatically reclaims unpinned retired artifacts and
unreferenced `managed-layers/`; run `server snapshot gc --limit 64` to trigger a
sweep immediately. For standalone OCI disk export, use `aenv-snapshot-image`
([Use a Snapshot Rootfs as an OCI Image](use.md)); for full upgrade and GC
details, see [Snapshot Metadata & Multi-Node Storage](../../deployment/snapshot-metadata.md).
