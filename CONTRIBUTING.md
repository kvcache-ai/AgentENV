# Contributing to AgentENV

Thank you for contributing to AgentENV. The project spans Rust and Go services, Firecracker, KVM, Linux networking, ublk, OverlayBD, snapshots, and distributed control-plane components. Focused reports and changes are essential for safe review.

## Human review and automation

AI assistance is welcome. Disclose who prepared the work, who posted it, and whether a person reviewed it. Use the same fields when submitting through the CLI or API.

**Content origin** covers the report and any proposed changes. Choose the last applicable option.

- **Human-written** — A person prepared the contribution without AI.
- **AI-assisted** — A person led the work, using AI for tasks such as editing, debugging, or drafting tests.
- **Agent-generated** — An agent independently found the issue and produced most of the report or patch. Keep this designation after human review.

**Human review** is crucial. Check the box yourself only if you reviewed the issue for accuracy or read the full PR diff and checked the reported validation results. An unchecked or missing box means human review is unconfirmed.

### Submission limits

- Keep unsolicited agent findings local. Do not scan for contributions to file, submit in bulk, or automate review requests or reminders.
- For findings from automated analysis or a repository audit, get a maintainer's invitation to fix the problem before opening a PR. Filing your own issue does not count as agreement.

Maintainers may close speculative, low-impact, bulk, or insufficiently reviewed submissions without a detailed technical review, even when the behavior is reproducible. Repeated violations may lead to contribution restrictions.

## Before opening an issue

Search open and closed issues and GitHub Discussions first.

Use the issue form that best matches the request:

- **Bug report** for an observed failure or a verified risk of serious harm.
- **Performance regression** for a measured comparison between exact versions.
- **Feature request** for a concrete user problem with acceptance criteria.
- **Documentation issue** for incorrect, missing, outdated, or unclear documentation.

Usage questions, early ideas, and open-ended design discussion belong in GitHub Discussions rather than the issue tracker.

Do not report security vulnerabilities in a public issue. Follow [SECURITY.md](SECURITY.md) and use the repository's private security advisory form.

Maintainers may close issues that:

- do not include enough information to reproduce or understand the problem;
- duplicate an existing issue or discussion;
- are general Linux, Firecracker, registry, or infrastructure support requests without an AgentENV defect;
- propose a technology without explaining the user problem or use case;
- contain unverified generated content instead of observed behavior and evidence; or
- remain unanswered after being marked as needing information.

## Bug reports

Describe what you were trying to do when you encountered the problem while using, deploying, developing, or testing AgentENV. Explain what failed and how it affected that work. A synthetic reproducer alone does not establish practical impact.

For serious risks such as data corruption, resource exhaustion, or lost updates from a race, you can report a verified failure path before an incident occurs. Explain the triggering conditions and consequences, cite the evidence, and distinguish observations from predictions. Report suspected vulnerabilities privately through [SECURITY.md](SECURITY.md).

A useful bug report includes:

- an exact release or commit;
- whether the source was modified;
- Linux distribution, kernel, architecture, and whether the host is bare metal or virtualized;
- KVM, ublk, filesystem, and storage details when relevant;
- the exact command, request, and redacted configuration;
- minimal numbered reproduction steps or an explanation of why reproduction is unsafe or impractical;
- expected and actual behavior;
- complete relevant logs with timestamps; and
- regression range and reproduction frequency when known.

Never include credentials, registry tokens, private image references, customer data, or other secrets.

## Feature proposals

Start with the problem and use case, not an implementation. Explain:

- who needs the feature and under what workload;
- why current behavior or workarounds are insufficient;
- observable desired behavior and acceptance criteria;
- alternatives considered;
- compatibility and operational impact; and
- explicit non-goals.

Large changes to APIs, sandbox lifecycle, snapshot or storage formats, distributed control-plane behavior, or host setup should have design agreement before implementation begins. Acceptance of an issue does not imply approval of a particular design.

## Pull requests

Before writing a substantial change, open or find an issue and align on the approach. You can submit straightforward small fixes and documentation improvements directly, subject to the [prior agreement rule for audit findings](#human-review-and-automation).

Keep each pull request focused on one coherent change:

- do not mix features, broad refactors, dependency updates, and unrelated formatting;
- explain non-obvious lifecycle, concurrency, storage, and failure-handling decisions;
- add tests for new behavior and regressions;
- update documentation and configuration examples;
- call out API, configuration, snapshot format, artifact layout, dependency, host-permission, and rollback impact; and
- use Conventional Commit prefixes such as `feat:`, `fix:`, `refactor:`, `ci:`, and `chore:`.

Generated code under `thirdparty/`, `src/api/generated/`, and `src/custom_extension_api/generated/` is machine-managed. Change the source schema and use the documented `make` target instead of manually editing generated files.

## Build and test

Common checks from the repository root are:

```bash
make
make fmt
make clippy
make test
make test-unit
make test-integration
make bench
```

For changes under `services/`, also run:

```bash
make -C services test
```

Use the narrowest relevant test while developing, then run the applicable repository checks before requesting review. Integration tests require root, `/dev/kvm`, network namespace support; if a required check cannot run in your environment, state that clearly in the pull request.

## Generated APIs

Use the existing code generation targets:

```bash
make firecracker-client
make envd-http-client
make agentenv-server
make custom-extension-client
```

Include both the schema/source change and regenerated output in the same pull request. The custom extension generator does not remove obsolete model files automatically, so remove orphaned generated files after schema deletions.

## Review expectations

Reviewers may request that a pull request be split when independent changes can be reviewed or reverted separately. A pull request is ready for review when:

- its purpose and scope are clear;
- relevant tests pass or skipped checks are explained;
- compatibility and operational risks are documented;
- generated files are reproducible from their source definitions; and
- commits and discussion do not expose sensitive information.
