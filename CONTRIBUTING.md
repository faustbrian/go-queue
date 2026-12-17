# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected module's docs.
2. Run the focused Go tests for the affected package.
3. Identify dependants among this repository's modules (`.`, `adapters/rabbitmq`, `adapters/service`).
4. Preserve unrelated work and generated/corpus provenance.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Specification behavior requires a decision record,
fixture coverage, and interoperability evidence.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain). Package-local
update bots are forbidden; the root policy owns every module and action update.

Specification-backed changes must follow the
[specification governance contract](AGENTS.md#design), update
the affected stable decision entries, and complete the Specification Decisions
section of the pull request template. An unresolved interpretation or stale
source pin is release-blocking; peer behavior cannot silently select policy.

Mutation testing is optional and local, not a prerequisite for ordinary
edits.

Do not add package-local workflows, permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

Use the Go version in `.go-version` for verification; the modules' minimum
remains Go 1.27.0. From the root, ordinary standalone tests need neither
sibling repositories nor services:

```bash
GOWORK=off go test ./... -count=1 -timeout=3m
```

Run the same command from an affected nested module to test that module. This
untagged route does not run the live-backend integration tests.

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec, for every
module. Tool versions are pinned in `tools/go.mod`, so the Go toolchain is the
only prerequisite. Run one step with `scripts/check.sh test` (or `build`,
`vet`, `lint`, `vuln`, `gosec`). `API_BASE=<commit> scripts/check.sh api` fails
on incompatible API changes since that commit; CI runs it against the pull
request's base.

Vet and tests use the `integration` build tag. The root module's NATS, NSQ,
Redis and Valkey tests start their own pinned containers, so they need Docker.
The service adapter's durable-backend tests need `TEST_REDIS_ADDRESS` and
`TEST_VALKEY_ADDRESS`. The RabbitMQ adapter's tests need the TLS broker that
`scripts/rabbitmq-adapter.sh` starts, which also needs jq, curl and openssl:

```bash
state="$(mktemp)"
RABBITMQ_ADAPTER_STATE_FILE="$state" scripts/rabbitmq-adapter.sh start
export RABBITMQ_ADAPTER_TASK_ROOT="$(jq -er .task_root "$state")"
export RABBITMQ_ADAPTER_LIVE_CONFIG="$(jq -er .live_config "$state")"
TEST_REDIS_ADDRESS=127.0.0.1:6380 TEST_VALKEY_ADDRESS=127.0.0.1:6379 scripts/check.sh test
scripts/rabbitmq-adapter.sh stop
```

Never point these tests at a shared or production service. Service
pod-integration exercises its separate Kind fixture and is not part of CI.

The selected root race checks atomic ring admission and release admission/drain
ownership, once within two minutes:

```bash
GOWORK=off go test -race . -run '^Test(RingCapacityIsAtomicUnderConcurrentEnqueue|ReleaseContextStopsAdmissionAndDrainsHandlersBeforeShutdown)$' -count=1 -timeout=2m
```

Normal tests execute saved fuzz seeds, not active exploration. CI runs a
10,000-iteration smoke for every native fuzz target. For a changed codec,
select one target and package for active exploration:

```bash
GOWORK=off go test ./job -run '^$' -fuzz '^FuzzDecodeE$' -fuzztime=2s -timeout=2m
```

glippy accepts the existing findings recorded in each module's
`.glippy-baseline.json`; new findings fail. Fix a finding, or suppress it
inline with `//glippy:ignore <rule> <reason>`. Secret scanning runs gitleaks
with `.gitleaks.toml`:

```bash
GOWORK=off go tool -modfile=tools/go.mod gitleaks git --config=.gitleaks.toml --redact --no-banner .
```

Reviewed false positives go in `.gitleaksignore` as exact finding
fingerprints. Nested module Make `check` targets retain their existing
contracts. Use the [release guide](docs/releasing.md) for deliberate release
checks and publication. Report unavailable or failing commands honestly.

## Adding A Module

Follow [repository structure policy](AGENTS.md#repository-structure). New modules
require an explicit purpose, ownership boundary, dependency review, full
quality gates, documentation, changelog, license, security policy and
compatibility plan.
