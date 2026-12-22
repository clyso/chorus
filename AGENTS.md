# AGENTS.md

Guidance for coding agents working in this repository.

## Project Overview

Chorus is a distributed, vendor-agnostic, S3-compatible tool for backup, migration, and routing between S3 storages. For features, setup and deployment, start with `README.md` and the docs it links to. The `Makefile` lists all build and check targets.

## Commands

```bash
go test ./...                                         # all tests; some e2e suites need Docker, see Testing
go test ./test/migration/ -run TestApi_Migrate_test   # single test
make test       # make pretty (formatting, lint, vuln, ...) and all tests; run before pushing
make gen        # go generate, e.g. mocks; run after changing a mocked interface
make proto-gen  # after changing proto/
```

## Architecture

### Core Components

- **Worker** (`service/worker/`, `cmd/worker/`): Central component that processes replication tasks from the work queue. Hosts gRPC API (port 9670) and REST API (port 9671) for management. Also serves webhook endpoints for receiving S3 bucket notifications and Swift events.

- **Proxy** (`service/proxy/`, `cmd/proxy/`): S3 proxy (port 9669) that routes requests to storages and captures data change events for replication.

- **Standalone** (`service/standalone/`, `cmd/chorus/`): All-in-one binary bundling Worker, Proxy, embedded Redis (miniredis), and fake S3 endpoints. For local development and testing.

- **chorctl** (`tools/chorctl/`): CLI tool for managing replications and routing. Communicates with Worker's gRPC API.

### Data Flow

1. **Event Capture**: Proxy intercepts S3 requests OR Worker receives webhook events (S3 bucket notifications, Swift events)
2. **Task Queue**: Events become tasks in Redis-based Asynq work queue
3. **Processing**: Worker processes tasks, comparing and syncing objects between storages
4. **Version Tracking**: Version vectors in Redis track sync state per object

### Key Packages (`pkg/`)

- `api/` - gRPC server implementation and REST gateway
- `config/` - Configuration loading (yaml.v3 + env var overrides)
- `policy/` - Replication and routing policy management
- `store/` - Redis data access layer
- `s3client/` - S3 client wrapper
- `tasks/` - Asynq task definitions, queue service and middleware
- `meta/` - Version vector metadata for sync tracking

Task handlers (replication, migration, diff, switch) live in `service/worker/handler/`; the object copy itself is in `service/worker/copy/`.

### Redis Data Model

Chorus uses 4 Redis databases:
- `appDB (0)`: Temporary storage, version vectors
- `queueDB (1)`: Asynq work queue
- `lockDB (2)`: Distributed locks for concurrent operations
- `configDB (3)`: Routing and replication policies

Redis key structures are documented in comments within `pkg/store/*.go` files (authoritative source). `docs/data-model.md` provides overview but may be outdated for policy/version sections.

### API Development

gRPC API defined in `proto/chorus/` (chorus.proto, policy.proto). REST API auto-generated via grpc-gateway.

To add new API:
1. Edit `proto/chorus/*.proto`
2. Add HTTP mapping in `proto/http.yaml`
3. Run `make proto-gen`
4. Implement in `pkg/api/`

## Testing

E2E tests live in `test/` and run Chorus in-process. Two kinds of storage backends:

- **Fake S3** (fast, no dependencies): in-process gofakes3 and miniredis, via `app.SetupEmbedded`. Used by `test/` and `test/migration`. Tagging and ACL are disabled there. If the behaviour can be reproduced with fake S3, test it this way.
- **Real storages** (needs Docker): MinIO, Ceph RGW, Garage, SeaweedFS and Swift run as containers, started with `test/env` (`env.NewTestEnvironment`, `env.AsMinio`, `env.AsCeph`, ...); Chorus runs against them via `app.SetupChorus`. Use them for vendor-specific behaviour. Example: `test/minio`.

Reuse the helpers in `test/app` and `test/env` instead of writing new setup code.

Use testify for new tests and suites. See `test/diff`, `test/env` and `test/versioned` for suite examples.

```bash
go test ./test/ ./test/migration/   # fake S3 only
go test ./test/...                  # everything, needs Docker
```

**What to test and what to keep:**
- Cover new features with e2e tests. Use unit tests for logic that needs no running Chorus, such as config, validation and policies.
- Test hard locally, on real storages too, and try to break the change. Commit only the few tests that would catch a regression, and keep the suite lean: every test adds to each CI run.
- Before adding a test, look for an existing one to extend with a case or an assert. Do not repeat what another suite covers.
- Test edge cases on fake S3. If a real storage matters, add a happy-path test on one. Prefer Ceph RGW, unless an existing suite on another storage already fits.
- Do not wait for real retries, timeouts or long sleeps: make the interval or limit configurable and set it low in the test.
- Bugs: first reproduce the bug on `main` with a minimal test, then agree on the fix. If a race cannot be reproduced reliably, do not commit a test for it.

**No flaky tests:** a test may fail only if the code broke a promise. Assert what is true in every allowed timing, not what usually happens on your machine.
- Concurrent calls: find in the code every result the API may return, including busy, timeout and conflict. Retry the temporary ones until a deadline and fail at once on any other error. Run such tests slowly and repeatedly before pushing: `GOMAXPROCS=1 go test -race -count=20 -run <test> <package>`.
- Require that the action succeeds in the end, otherwise the test can pass without testing anything. Put the strict checks on the final state.
- If the order matters, force it with a hook, gate or fake clock, never with `sleep`.
- Check that the test fails for the reason you expect: a timeout does not prove the bug.

**Test style:**
- Use `r := require.New(t)` at the start of each test/subtest, then `r.NoError()`, `r.Equal()`, etc.
- Use table-driven tests where appropriate
- Use testify/require (not assert) for assertions
- Test names explain themselves; put context in assertion messages, not comments
- In `TestMain`, run cleanup before `os.Exit`: deferred calls do not run after it

**Example tests to learn from:**
- Simple: `test/migration/restart_repl_test.go`
- Complex flows: `test/migration/switch_test.go`

## Local Development & Manual Testing

**Run standalone** (all-in-one: Worker + Proxy + embedded Redis + 2 fake S3 storages):
```bash
go run ./cmd/chorus &  # runs in background
# Kill when done: pkill -f "cmd/chorus"
```

**Interact with S3** using s3cmd (credentials printed by standalone on startup):
```bash
s3cmd mb s3://test -c <config>
s3cmd ls s3://test -c <config>
```

**Use chorctl CLI** to call Chorus management API:
```bash
cd tools/chorctl && go run . dash
cd tools/chorctl && go run . repl add -u user1 -b mybucket -f one -t two
cd tools/chorctl && go run . --help
```

**Call REST API directly**:
```bash
curl http://localhost:9671/storage
curl http://localhost:9671/version
```
OpenAPI spec: `proto/gen/openapi/chorus/chorus.swagger.json`

**Docker-compose alternative**: See `docker-compose/README.md` for containerized setup with fake S3 backends.

## Configuration

Each service has:
- Config struct definition: `service/<name>/config.go`
- Default values: `service/<name>/config.yaml`

Override defaults with `-config <path>` flag. Configuration uses yaml.v3 with deep merge for multiple YAML files.

Env var overrides: `CFG_<PATH>` where path segments are separated by underscore (e.g., `CFG_REDIS_PASSWORD`, `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD`). Env vars only work for fields that exist in YAML.

Storage credentials can be configured statically in config or dynamically via the Credentials API.

## Code Conventions

- Unexported unless used outside the package. Declare variables right before first use.
- Comment only non-obvious logic; no comments that restate the code.
- Write comments for someone reading the code after it is merged, not for the reviewer of the change. Do not describe the change, its history or why it was made ("now", "moved", "no longer", "cannot be changed with the new RPC").
- Do not add or rewrite comments on code whose behaviour your change does not touch.
- Proto comments are API docs for a caller who knows S3 and the Chorus public API, not its internals. Say what a field means, its default, and when it takes effect. State each fact once, where the caller looks for it, e.g. enum values on the enum, not on every field that uses it.
- Use the shared sentinel errors in `pkg/dom` (`ErrNotFound`, `ErrInvalidArg`, ...) instead of package-local ones. Compare errors with `errors.Is`, never `==`.
- Do not assume S3, Ceph RGW or other storage behaviour from general knowledge: verify it against docs, source or a test with a real storage.

## Creating a Pull Request

Follow [CONTRIBUTING.md](CONTRIBUTING.md) and fill in `.github/PULL_REQUEST_TEMPLATE.md`. Before opening or updating a PR:

- [ ] A GitHub issue exists and the PR links it (`Closes #N`). Only tiny fixes may go without one.
- [ ] Every commit is signed off (`git commit -s`); CI checks DCO.
- [ ] The branch is rebased onto the latest `main`.
- [ ] `make test` passes and leaves no uncommitted changes.

If `make vuln` fails: upgrade the affected module (`go get <module>@<version>`, `make tidy`) in a separate commit. If the fix is a newer Go version, also update it in the other places that use it, such as Dockerfiles and CI workflows. If there is no fix yet, add it to `.govulncheck-ignore.yaml`.

## Helm Chart

The chart is in `deploy/chorus`. After changing it:

- Run `helm lint ./deploy/chorus --strict`, with default values and with the options you touched enabled (CI also lints with all components enabled, see `.github/workflows/ci-helm.yml`).
- Render it with `helm template` for the default values, each affected file in `deploy/chorus/examples/`, and every combination of the options you changed. Read the output and check the manifests are valid (e.g. `helm template ... | kubeconform -strict -ignore-missing-schemas`).
