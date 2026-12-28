# BuildKit Template Build Internals

This page describes the internal worker, cache, publication, and recovery
lifecycle behind `aenv build`. For the user-facing command and configuration,
see [Create Your Template](../concepts/templates/creating.md#aenv-build).

## Worker Preparation and Reuse

The server provisions and releases an internal worker for each Dockerfile build.
The first build prepares a reusable builder template snapshot (`aenv-builder-<hash>`)
in the configured snapshot repository. Nodes sharing that repository restore the
same builder template and attach a new cache volume before starting BuildKit.

The builder template is internal: every team's builds launch it, but it never
resolves or lists for a team, so a team's template with the same alias cannot
stand in for it. Only an admin request can inspect or delete it, by ID or alias.
A worker runs as the team that started the build, and custom extension hooks
receive that team's `teamId`.

Concurrent first requests on one node share initialization. Simultaneous first
builds on different nodes may both prepare a builder; subsequent builds reuse
the published snapshot. Builder image, CPU, memory, virtualization mode, and
readiness setup identify that snapshot, so changing those inputs prepares a new
one. Deleting the builder template with an admin request lets the next build
recreate it while active workers finish cleanly. Workers are internal and do not
appear in public sandbox listings or endpoints.

## Build Cache Lifecycle

Each team has its own read-only cache volume (`aenv-buildkit-cache`), so one
team's builds never read or change another team's cache. Each build clones its
team's cache volume into its own writable work volume
(`aenv-buildkit-work-<build-id>`). A team's sequential builds inherit the
preceding build's instruction cache and `RUN --mount=type=cache` data. Its
concurrent builds fork the same cache volume without waiting; their additions
are not merged, and the last successfully published cache updates
`aenv-buildkit-cache` in place. Both volumes belong to the team and appear in
its volume list; deleting the cache volume makes the next build start from an
empty cache.

After image import, the node stops BuildKit, checkpoints and publishes its work
volume through the normal volume capture path, and stops the VM without saving
its memory, rootfs, or device state. A failed shutdown or cache capture leaves
the team's cache unchanged. Volume ownership remains held until the VM stops.

Cache publication uploads only missing layers and atomically swaps the cache
volume's backing layers so superseded layers become eligible for SQL layer GC
once active clones release them. Failure to publish the cache does not fail an
otherwise successful build. BuildKit's garbage collector manages the cache contents.

## Image Publication

The node reads the completed image directly from the builder by SHA-256 digest,
verifies its bytes, and converts only missing layers by reusing the
content-addressed OverlayBD cache used for registry imports. The image does not
travel through the CLI. Only the final image configuration becomes template
configuration; intermediate stages and build arguments do not become template
environment variables.

Registry credentials come from the local BuildKit session and normal Docker
credential configuration. Cache sharing stays within the snapshot repository's
existing API-key trust boundary.

## Cancellation and Recovery

Cancellation and deadlines release the worker and discard its incomplete cache
child. If the client disappears, the build deadline eventually triggers the
same cleanup. Server restart queries `build_jobs` rows owned by the restarting
node in the metadata database, releases any orphaned work cache volumes, and
marks interrupted builds as failed. Failed cleanup is retained in memory and
retried while the server runs. Active builds prevent template deletion until
cancellation or completion.
