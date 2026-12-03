# Use a Snapshot Rootfs as an OCI Image

Capturing a snapshot and starting it with `aenv start <snapshot>` restores the complete snapshot state. If
you only need the captured root filesystem, you can instead publish it as an
OCI image and cold-start sandboxes from that image.

## Publish an Image When Creating a Snapshot

AgentENV can automatically create and publish an OCI image of the snapshot
rootfs whenever you create a snapshot. For snapshots backed by OSS and created
from an OverlayBD-native OCI image, enable automatic publication in your
AgentENV config file (`config/default.toml`, or the file selected by
`AENV_CONFIG_PATH`):

```toml
[snapshot]
repository_backend = "oss"

[snapshot.image_publish]
enabled = true
```

Create the snapshot:

```bash
aenv snapshot create <sandbox-id> --name my-checkpoint
```

The command prints `Created snapshot <snapshot-id>`. When source-registry
publication succeeds, the rootfs is published to the original source repository
under the tag `agentenv-snapshot-<snapshot-id>` and can be used to cold-start a
sandbox:

```bash
aenv start --cold registry.example.com/team/app:agentenv-snapshot-<snapshot-id>
```

## Export an Existing Snapshot Disk Image

You can manually export the rootfs (or an attached drive via `--image-idx`) of
an existing snapshot as a standalone OCI image using `aenv-snapshot-image`
(built from source with `make build-snapshot-image`):

```bash
make build-snapshot-image
sudo install -m 0755 target/debug/aenv-snapshot-image /usr/local/bin/aenv-snapshot-image

IMAGE_REF=$(aenv-snapshot-image <snapshot-id-or-alias> \
  --target-repository registry.example.com/team/app \
  --tag release-1)
aenv start --cold "$IMAGE_REF"
```

`aenv-snapshot-image` writes a single bare image reference line to stdout (logs
go to stderr), so it composes directly in scripts.

| Argument or option | Default | Description |
| --- | --- | --- |
| `<snapshot-id-or-alias>` | Required | Snapshot whose disk image is exported. |
| `--target-repository <registry/repository>` | Snapshot's recorded publication repository or unique external source | Destination OCI repository including the registry host. |
| `--image-idx <index>` | `0` | Disk image to export: `0` for rootfs, `1..=N` for attached drives in committed order. |
| `--tag <tag>` | `latest` for an explicit target, or `snapshot-<snapshot-id>` when inferred | Tag for the exported image. |
| `--config <path>` | `AENV_CONFIG_PATH`, then the default config path | AgentENV config used to locate the snapshot directory and repository. |

The exported image can be stored in an OCI registry, shared independently of
the AgentENV snapshot repository, and used to cold-start new sandboxes. When
exporting the rootfs (`--image-idx 0`), the exported image inherits the
captured root filesystem and OCI runtime configuration (such as `Env` and
`WorkingDir`), but not the snapshot's memory or running-process state; attached
drive exports (`--image-idx 1..=N`) publish the drive layers with a minimal OCI
config.
