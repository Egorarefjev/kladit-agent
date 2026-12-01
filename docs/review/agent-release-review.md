# Agent release review (in progress)

PR: #27, dev → main (explicitly confirmed by owner).
Base: `30cb807194b8ad0f22b43d15a0877671d0833cf5`.
Initial head: `7387efb0bc8c3d43b7701a0f5b594d911fc4739d`.

Scope: complete PR diff and connected agent code; companion application read only for specific contracts.

## File map

### 1. Lifecycle and release

Status: in progress.
- `.github/workflows/ci.yml`
- `packaging/systemd/kladit-worker.service`
- `scripts/check-package.sh`
- `scripts/install.sh`
- `scripts/package.sh`
- `scripts/uninstall.sh`
- `scripts/update.sh`
- `scripts/worker-install.sh`
- `scripts/worker-maintenance.sh`
- `tests/update-systemd.sh`
- `tests/worker-systemd.sh`

### 2. Transport and policy

Status: in progress.
- `internal/connection/client.go`
- `internal/connection/job_logs.go`
- `internal/connection/job_logs_test.go`
- `internal/connection/job_results.go`
- `internal/connection/job_results_test.go`
- `internal/connection/jobs.go`
- `internal/connection/jobs_test.go`
- `internal/policy/worker.go`
- `internal/policy/worker_test.go`

### 3. Execution, journal, control

Status: in progress.
- `internal/worker/completion_linux.go`
- `internal/worker/completion_linux_test.go`
- `internal/worker/container_profile_linux.go`
- `internal/worker/control_linux.go`
- `internal/worker/control_linux_test.go`
- `internal/worker/docker_linux.go`
- `internal/worker/drain_linux.go`
- `internal/worker/drain_linux_test.go`
- `internal/worker/gpu_linux.go`
- `internal/worker/gpu_linux_test.go`
- `internal/worker/inputs_linux.go`
- `internal/worker/inputs_linux_test.go`
- `internal/worker/journal_linux.go`
- `internal/worker/logs_linux.go`
- `internal/worker/logs_linux_test.go`
- `internal/worker/maintenance_linux.go`
- `internal/worker/maintenance_linux_test.go`
- `internal/worker/preflight_linux.go`
- `internal/worker/readiness_linux_test.go`
- `internal/worker/result_stream_linux.go`
- `internal/worker/result_stream_linux_test.go`
- `internal/worker/results_linux.go`
- `internal/worker/results_linux_test.go`
- `internal/worker/runner_linux.go`
- `internal/worker/runner_linux_test.go`
- `internal/worker/secrets_linux.go`
- `internal/worker/secrets_linux_test.go`
- `internal/worker/spec_linux.go`
- `internal/worker/state_linux.go`
- `internal/worker/worker.go`
- `internal/worker/worker_linux.go`
- `internal/worker/worker_linux_test.go`
- `internal/worker/worker_other.go`

### 4. Inputs, secrets, GPU, logs, results

Status: in progress.

### 5. CLI, metrics, documentation

Status: in progress.
- `AGENTS.md`
- `README.md`
- `cmd/kladit-agent/main.go`
- `cmd/kladit-agent/main_test.go`
- `cmd/kladit-agent/worker.go`
- `docs/PROTOCOL.md`
- `docs/WORKER.md`
- `internal/metrics/metrics.go`

## Evidence and limits

- Repository AGENTS.md and relevant Go/security/simplification/review skills read.
- No Docker daemon or systemd PID 1 in local executor; never use connected servers. Native Docker and systemd tests must be confirmed by CI.
- Preparing Go 1.25.0 toolchain locally; system executable named go is unrelated.

## Findings under investigation

- Worker installer lacks shared lifecycle lock; concurrent uninstall/update can race activation.
- Installer/unit still describe execution as disabled despite implemented runner.

## Next step

Complete lifecycle block, add focused regressions for confirmed issues, then validate journal/execution and streaming scenarios.

## Lifecycle block

Reviewed all lifecycle scripts (including unchanged bootstrap/install dependencies),
systemd units, package/check scripts, CI/release workflows and disposable systemd fixtures.
Confirmed activation race: worker-install did not take FD 9, so update/uninstall could
remove credentials/binary during activation. Added the same directory flock before
credential/profile checks. Disposable CI regression holds that lock and verifies
check-mode refusal without creating policy/unit/user. Shell syntax passed locally;
actual systemd execution requires CI. Existing refusal on partial profiles preserves
UID/state; automatic replacement/cleanup would risk identity/results and was not added.
Installer success text/readiness documentation are stale; defer wording to docs block.

Baseline Go 1.25.0 race run: CLI, connection, metrics and policy passed. Worker tests
requiring Unix sockets fail with `socket: operation not permitted` in this executor;
not a product failure, not skipped or claimed passed. No Docker/systemd available.
Next: execution and journal scenarios, transport contracts and result/log tests.

## Execution, security, resources and architecture blocks

Reviewed every changed Go source and its tests: connection jobs/logs/results;
worker policy; journal/state/spec; supervisor/runner/control/drain/maintenance;
Docker/preflight/profile/GPU; inputs/secrets; logs/completion/listing/streaming;
CLI/default credentials and shared host memory metrics. Also read existing TLS,
enrollment/config/token, metrics collection/policy and lifecycle callers.
Read-only application contract reference: dev `067ad64cd7b3f5a75a1963e02f0438b70fc25f10`,
job-sync/event/spec and scoped result metadata/grant/stream routes; setup/removal
callers checked only for agent script compatibility. No application changes/review.

Confirmed P1: a valid <16 KiB wire spec containing HTML characters expands beyond
64 KiB with Go JSON escaping. Independent P1: permitted long secret bindings plus
one unacknowledged 8 KiB log chunk exceed 64 KiB. Original code fails both regression
cases before restart. Journal now uses non-HTML JSON encoding and a shared 256 KiB
read/write bound covering wire spec + policy bindings + spool + runtime metadata.
Existing private-file/flock/atomic rename/fsync guarantees and old records retained.
Targeted race tests passed for journal, completion, result reads/streaming, policy,
GPU fixtures, input/secret bindings and rejection replay, drain/maintenance, canonical
spec, log parsing/bounds and supervisor cases not requiring Unix sockets (14.95s).
New realistic long-path regression rerun pending. No unsafe live-host operations.

No further confirmed transition, duplicate-start, credential leak or ownership defect
found. Kept separate log/event sequences, exact unacknowledged replay, durable exit/
completion, start-intent barrier, fail-closed unknown, TERM/KILL and lease fencing.
No speculative HTTP/persistence abstraction or test deletions: transport lifecycles,
response bounds and security/recovery guarantees differ despite similar code.
Output/log retention and generation retirement remain operator-controlled; no cleanup
of arbitrary Docker objects, datasets, secrets, results or journals was added.

CI on `3725286e200be36afd9dae14b2117a92d20207be`: race/vet/native Docker and bundles
passed; disposable systemd install/update/remove stage still running at last check.
Next: commit journal fix; remove obsolete development progress from operational
worker docs, correct stale readiness/installation wording; final build/CI on final SHA.
