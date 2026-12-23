# Working on AgentENV

Edit `CLAUDE.md` directly. `AGENTS.md` is a symlink to it.

AgentENV runs Firecracker microVMs. The Rust workspace contains the node
server and `aenv` CLI. The gateway, scheduler and local Compose planner
share a [Go module](services/README.md).

## Automated contributions

Follow the [contribution policy](CONTRIBUTING.md#human-review-and-automation)
even when running with full autonomy or using a contributor's account.

- Keep unsolicited findings local. Do not scan for contributions to file,
  submit in bulk, send automated reminders, or request reviews on your own.
  For audit findings, open a PR only if a maintainer has invited the fix.
- When drafting or posting issues and PRs, disclose who produced the work
  under **Content origin**. Use `Agent-generated` if you independently found
  the issue and produced most of the report or patch.
- Never check the **Human review** box, even with permission to submit.
  Preserve the existing checkbox state when editing an issue or PR.

## Validation

Run commands from the repository root as a non-root user. Start with the
affected tests. Cover behavior changes with regression tests and explain
any skipped checks.

- **Rust** — Build with `make build-server` or `make build-aenv`. Run
  `make fmt`, `make clippy` and the relevant suites below. The [Makefile](Makefile)
  selects specific [workspace members](Cargo.toml). Test omitted crates
  directly. For a focused check, try `cargo test -p agentenv --lib module_cycles`.
- **Go** — Run `make -C services fmt-check vet test`. For shared packages,
  also run `(cd services && go test ./...)`.
- **Documentation** — Run `git diff --check` and verify links and commands.
  Documentation-only changes can skip runtime tests.

Use isolated paths for runtime tests. Never reuse live server state.
Set both variables in the same shell to avoid inheriting a live dependency path.

```bash
AENV_TEST_STATE_DIR="$(mktemp -d)"
export AENV_TEST_STATE_DIR
export AENV_TEST_DEPS_PATH="$AENV_TEST_STATE_DIR/deps"
```

Even `make test-unit` runs privileged ublk tests. Use the Makefile's
[capability runner](scripts/run-with-capabilities.sh) and environment for
privileged tests. `make test-agent-integration` needs Linux, `/dev/kvm`, ublk
and network namespaces. Both that suite and `make test-ublk` use Docker for MinIO.

## Before changing behavior

- Trace node requests through the [architecture](docs/src/internals/architecture.md).
  Check [artifact ownership](docs/src/internals/persistence-artifact-inventory.md)
  before changing publication, recovery or cleanup.
- Read the relevant [snapshot](docs/src/concepts/snapshots/index.md),
  [volume](docs/src/concepts/volumes/index.md), [P2P](docs/src/internals/p2p-design.md)
  or [extension](docs/src/concepts/custom-extension/index.md) contract. For
  template builds, follow the [test guide](docs/src/internals/template-builder-testing.md).
- Keep [defaults](config/default.toml), the [configuration reference](docs/src/configuration/reference.md)
  and [environment variables](docs/src/configuration/env-vars.md) in sync.
  Use `AENV_CONFIG_PATH` to select a test configuration.

## Generated code

Edit the source schema and commit regenerated output with it. Remove obsolete
custom extension models after schema deletions.

| Schema | Regenerate |
| --- | --- |
| [Node HTTP API](src/api/openapi.yml) | `make agentenv-server` |
| [Custom extensions](src/custom_extension_api/openapi.yml) | `make custom-extension-client` |
| [Firecracker](thirdparty/firecracker-client/firecracker.yaml) | `make firecracker-client` |
| [Guest envd](thirdparty/envd/http-client/envd.yaml) | `make envd-http-client` |
| [Scheduler gRPC](services/api/proto/scheduler.proto) | `make -C services proto` |

[build.rs](build.rs) compiles the Rust scheduler client during the node build.
After scheduler schema changes, build and test both languages. For Firecracker
upgrades, update binary packaging and the [dependency manifest](config/deps_manifest.toml)
together and follow the [upgrade checklist](docs/src/internals/sandbox-testing.md).

## Submitting changes

Follow [CONTRIBUTING.md](CONTRIBUTING.md). Use Conventional Commits, push
branches to a fork and target `kvcache-ai/AgentENV` for pull requests. Use the
[PR template](.github/pull_request_template.md) or the applicable
[issue form](.github/ISSUE_TEMPLATE/), including from the CLI.
