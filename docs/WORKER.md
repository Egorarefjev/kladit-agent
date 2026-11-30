# Opt-in worker — Jobs steps 3–9d1

Canonical plan: [Kladit Jobs MVP](https://github.com/Egorarefjev/kladit/blob/dev/docs/kladit-jobs-mvp.md).
Wire contract: [Jobs sync v1](https://github.com/Egorarefjev/kladit/blob/dev/docs/job-sync.md).
Application UI steps 9a–9c (#68–#70) are merged into dev (`5501d79`);
agent step 8g (#25) is merged at `e3cb548`. Step 9d1 starts from that agent dev.
Feature PRs target dev; main is outside this stage's scope.

| Step | PR | Status | Decisions | Next |
| --- | --- | --- | --- | --- |
| 3 | [agent #15](https://github.com/Egorarefjev/kladit-agent/pull/15) | Merged in dev, bcca01a | Separate unit/policy, stable generation, private journal; metrics untouched | 4 |
| 4 | [agent #16](https://github.com/Egorarefjev/kladit-agent/pull/16) | Merged in dev, 369479b | Deterministic create; durable one-way start intent; inspect-only recovery; CPU/RAM/GPU profile; readiness remains false | 5 |
| 5 | [app #64](https://github.com/Egorarefjev/kladit/pull/64) | Merged in dev, c80508b | Bounded backend log chunks | 6a |
| 6a | [agent #17](https://github.com/Egorarefjev/kladit-agent/pull/17) | Merged in dev, 8e90e70 | Local cancel/timeout independent of sync; persisted TERM/KILL and exit evidence; readiness remains false | 6b |
| 6b | [agent #18](https://github.com/Egorarefjev/kladit-agent/pull/18) | Merged in dev, e433322 | Independent bounded durable stdout/stderr delivery; restart/retry and truncation; readiness remains false | 7 |
| 7a/7b | [app #65](https://github.com/Egorarefjev/kladit/pull/65), [#66](https://github.com/Egorarefjev/kladit/pull/66) | Merged in dev, 132e396 | Owner-scoped result read control, streaming relay/Range, lifecycle guards | 8a |
| 8a | [agent #19](https://github.com/Egorarefjev/kladit-agent/pull/19) | Merged in dev, f86c8db | Durable local output completion and ordered terminal reporting | 8b |
| 8b | [agent #20](https://github.com/Egorarefjev/kladit-agent/pull/20) | Merged in dev, 8aeb133 | Scoped, bounded output listing | 8c |
| 8c | [agent #21](https://github.com/Egorarefjev/kladit-agent/pull/21) | Merged in dev, 50121be | Scoped binary streaming and Range resume | 8d |
| 8d | [agent #22](https://github.com/Egorarefjev/kladit-agent/pull/22) | Merged in dev, 82c42db | Local input allowlist and pinned read-only dataset mount | 8e |
| 8e | [agent #23](https://github.com/Egorarefjev/kladit-agent/pull/23) | Merged in dev, fb114a1 | Local secret file allowlist and pinned read-only mounts | 8f |
| 8f | [agent #24](https://github.com/Egorarefjev/kladit-agent/pull/24) | Merged in dev, 746fd24 | Durable CLI drain/resume and idle acknowledgement | 8g |
| 8g | [agent #25](https://github.com/Egorarefjev/kladit-agent/pull/25) | Merged in dev, e3cb548 | Worker update/uninstall under a retained journal lease | Backend recovery/UI |
| 8h/9a–9c | [app #67](https://github.com/Egorarefjev/kladit/pull/67), [#68](https://github.com/Egorarefjev/kladit/pull/68), [#69](https://github.com/Egorarefjev/kladit/pull/69), [#70](https://github.com/Egorarefjev/kladit/pull/70) | Merged in app dev, 5501d79 | Owner recovery, worker controls, create/status/cancel, logs and results | 9d |
| 9d1 | [agent #26](https://github.com/Egorarefjev/kladit-agent/pull/26) | Pending review | Local runtime readiness replaces the fixed false advertisement; checks stay independent of local stop/timeout | 9d2: API/worker Docker integration |

One PR at a time. Verify merges before continuing. After reviewing step 4, future scopes should be split into independently complete
PRs before implementation where possible; no chain of unfinished dependent PRs.
The next application PR updates its canonical progress table with this merged agent
step. Step 9d is split before further implementation: 9d1 local runtime readiness;
9d2 real API/worker Docker workflow with restarts, cancellation, logs and results;
9d3 disposable NVIDIA/host-reboot verification and activation after successful checks.
A merge publishes no release and installs nothing on user machines.

## Activation and current boundary

`kladit-agent worker` is a separate long-lived systemd unit. Existing metrics policy,
oneshot timer, enrollment and metrics 204 do not change. The normal installer grants
no Docker access. On an existing connected, worker-capable installation:

```sh
sudo sh scripts/worker-install.sh --allow-docker-worker --check
sudo sh scripts/worker-install.sh --allow-docker-worker
```

The check changes nothing. Installation refuses an existing worker user, unit, policy
or state. It refreshes the installed uninstaller from the bundle before activation,
since binary-only updates retain old helpers. Only the worker unit gets Docker group
membership. The static user has no login/home; systemd LoadCredential delivers a
private token, never an argv/env bearer. Worker directories are 0700, files 0600.

**This remains a disposable integration profile. Keep `JOBS_ENABLED=false`.**
Before each sync, an allowed, non-draining worker now advertises the result of the
existing read-only runtime preflight: Docker access, supported rootful Linux/cgroup
limits and local free-memory/disk thresholds. Denied/draining workers advertise false.
A runtime failure resets readiness on the next sync; success is not cached.
The five-second probe runs in the bounded sync task, so local stop/timeout observations
continue while Docker `/info` is stalled. `--check` runs the same prerequisite probe.

Readiness describes local prerequisites, not authorization to start or proof of GPU
suitability. Backend feature flag and owner permission remain separate; every create
and start still checks the current policy, assignment/ACK/start permit, resources and
requested GPU. Do not enable Jobs until the remaining 9d2/9d3 integration checks pass.
Cancellation/timeout, bounded durable logs, local completion, result reads, CLI drain
and guarded maintenance are implemented in steps 6–8; backend recovery and UI are
merged in application steps 8h/9a–9c.

Rootful Docker socket access grants host-level authority if the worker is compromised.
This profile is for the owner's trusted workloads on a dedicated Linux worker, not
foreign untrusted code or a host sandbox. `PrivateDevices=no` on this worker unit
allows local NVIDIA device inspection; the metrics unit is unchanged. Unit hardening
cannot turn rootful Docker access into a security boundary against a captured runner.

## Policy and supported resources

The separate worker policy is deny-by-default and reloaded before every sync/start:

```json
{
  "version": 1,
  "capabilities": { "jobs.execute": true },
  "limits": { "cpu_millis": 1000, "memory_bytes": 1073741824, "timeout_seconds": 3600 },
  "min_free_disk_bytes": 1073741824,
  "min_free_memory_bytes": 67108864,
  "gpus": [],
  "gpu_idle_memory_bytes": 0
}
```

Limits, safe integers, unknown fields, duplicate keys and oversized policy fail closed.
At most 16 unique GPU UUIDs are allowed. Idle GPU memory allowance is local and capped
at 1 GiB; default zero. Before create and again immediately before start, require
rootful Linux Docker, cgroup v2 and CPU quota/memory/swap/PID support, host free RAM
at least the job memory limit, free disk and a matching image architecture.
The Docker profile requires CPU at least 10 millis and memory at least 6 MiB;
smaller unsupported limits fail explicitly.

GPU requests must select one explicitly allowlisted UUID. Fresh bounded two-second
`nvidia-smi` CSV queries check total/used VRAM, zero utilization, disabled display/MIG,
default compute mode and no compute processes on that GPU. Unknown/missing data deny
start. VRAM is a suitability check, not a quota. This cannot prevent another host
process taking the GPU after preflight; dedicate the worker. NVIDIA driver/runtime
behavior still requires a real GPU integration host.

Output storage remains the default local profile. Steps 8d/8e support allowlisted input IDs and secret refs; other
storage IDs and remote/delete-source destinations fail explicitly; they are never
silently ignored or translated into arbitrary host paths. Remaining local resource
and lifecycle gates must be completed before exposing their UI. Public digest-pinned
images only; no registry credentials or host shell. Images with Docker VOLUME metadata
are rejected rather than adding implicit writable volumes.

The typed bounded spec is validated against local maxima and the backend spec hash.
Canonical JSON preserves exact integers and JSON.stringify string escaping; a golden
fixture from the actual JavaScript backend covers HTML characters and Unicode.
Runtime/device env from a job is rejected. Effective controlled env must be unique
and exactly match the requested profile, including disabled MIG administration. Container env explicitly overrides image
NVIDIA visibility/capabilities and CUDA visibility; DeviceRequests selects the UUID.

## Container profile and state

Name `kladit-<attempt UUID>` and labels bind job, attempt, spec hash and generation.
Pull/inspect image before create, pin the resolved image ID, and verify container ID,
image, labels and the effective container resource/security profile before adopting
an existing container. No automatic container removal.
Create can be retried only through deterministic-name lookup, not a blind new container.

Fixed profile: restart=no, no auto-remove/privileged/host PID/IPC/network or ports,
cap-drop ALL, no-new-privileges, read-only rootfs, private IPC, bounded tmpfs/shm/PIDs,
CPU CFS quota and hard RAM limit with swap disabled. Entrypoint/Cmd are replaced by
explicit argv. Image healthchecks are disabled. UID/GID equal the local worker's
static UID/GID. A per-attempt output directory is bind mounted at `/output:rw`,
which is also the working directory. Local Docker logging is bounded/non-blocking;
backend chunk delivery is described below. Bind output has no hard disk quota.

Assignment persistence precedes `preparing` seq 1. Nonterminal ACK marks that report
confirmed without discarding the active record. Start additionally requires owner
permission, the same assignment, a preparing ACK, a fresh start permit, an unexpired
preparation deadline and a fresh local policy/preflight. Immediately before the
single Docker start call, persist `start_intent`, container ID and a provisional
local deadline. The observed Docker start timestamp later fixes the runtime deadline.

After restart or a lost create/start response, inspect before any new sync/start:

- Created with no start intent: preparation may continue under a new valid permit.
- Running/exited after intent: report the first start once; then observe, never restart.
- Created/absent after intent, mismatched labels/ID/image or unknown state: preserve
  the reservation and report `unknown`; never retry start.
- Exit: retain output/container and report `finalizing`; durable local completion
  must precede terminal reporting and the ACK that releases the slot.

An unacknowledged event is replayed unchanged. Durable terminal tombstones survive
restarts and redelivery. Step 3 terminal journal records are still readable. Files
use an os.Root anchor, no-follow/private regular checks, exclusive retained flock,
file fsync, atomic rename and directory fsync. Missing/corrupt state never invents
a new generation. History is bounded to 1024 tombstones; no automatic state wipe.
Update/uninstall require completed drain and a retained maintenance lease (8g).

## Cancellation and runtime timeout (6a)

One supervisor loop owns the journal. A single bounded HTTP sync runs separately;
local Docker observations continue every second with a two-second request budget,
including during API outages. Cleanup rechecks local policy even when no ACK arrives.
Invalid/disabled policy, owner cancellation/disable, preparation/runtime timeout and
permanent control rejection stop only the container whose full ID/image/identity
labels match the persisted attempt. HTTP 401/403 also triggers local cleanup.

Stop reason and TERM intent are persisted before signalling; after ten seconds,
escalate to KILL. Restart retains that grace deadline and never repeats start.
A successful signal response is not exit proof: inspect must observe an exit before
terminal status. An absent container after start intent remains unknown/reserved.
An exit observed before stop begins wins over a late cancel. Pending lifecycle reports
remain byte-for-byte stable until ACK; durable exit evidence waits locally, then
running/finalizing/terminal reports advance in order. Natural exits proceed through finalizing and local completion (8a). Stopped
containers/output are kept.

Stopping the supervisor itself releases the journal lock and preserves its state;
it does not kill a workload merely for a service restart. Local timeout needs a running
supervisor and responsive Docker: this is not a host-independent execution guarantee.

## Bounded log delivery (6b)

Requires application step 5 / migration 014, already merged into application dev.
The separate machine-authenticated `/api/v1/agent/jobs/logs` contract is
[job-logs.md](https://github.com/Egorarefjev/kladit/blob/dev/docs/job-logs.md).
One sequence combines stdout/stderr; raw bytes (including NUL and partial UTF-8)
are sent as base64 in chunks of at most 8192 bytes. Short messages from the same
stream are batched into one chunk. Docker timestamps/framing are removed. No workload text, raw response or assignment credential enters service logs.

Each attempt retains one pending chunk and two Docker cursors in its private,
atomic/fsynced journal. Collection and upload are separate bounded tasks: persist
before upload, replay the identical chunk after a lost response or restart, and
advance only after its exact ACK. Lifecycle events have independent sequences.
Terminal ACK moves this spool into the existing bounded tombstone history; tails
continue round-robin even when another attempt is current. The in-memory queue
rebuilds on restart and examines at most 16 old records per pass. This does not hold or
release the compute slot. The existing 1024-attempt history limit also bounds spool
storage (at most 8 MiB raw pending bytes, plus bounded specs/cursors/JSON overhead).

One log task at a time runs independently from sync and local TERM/KILL observation.
Collection has a two-second budget, upload ten seconds; uploads are at most one per
second. Transient/429 failures use capped backoff and bounded Retry-After. Local
policy is checked before both collection and upload. Owner disable can still drain
already assigned logs; local execute denial suppresses log data. Upload 401/403
also triggers local cleanup. Gap/conflict/expired/permanent log rejections retain a
blocked spool for reconciliation without rebasing sequence or stopping compute.

Collection replays only the current timestamp boundary (`since` with nanoseconds),
verifies its timestamped prefix hash, and caps boundary reads at 16 MiB with constant
memory. This avoids rescanning the entire attempt for every chunk. Both streams
must reach EOF after observed Docker exit before collection finishes normally.
Missing/foreign containers, changed retained prefixes, unsupported/malformed frames,
10 MiB payload or 16384 data chunks close with one durable empty truncation marker.
A backend quota rejection replaces the rejected data only when it confirms that
same sequence is still unconsumed. Marker retries are identical too.

Docker's existing local/non-blocking 10 MiB log configuration stays bounded. Logs
are best effort before capture: Docker can drop bytes under buffer pressure, or
rotate before a first cursor exists, without exposing a loss counter. Those losses
cannot be proved by this API; this is not a lossless audit log. Observed cursor
losses are always marked. Local completion is described below; file streaming is described below.

## Local output completion (8a)

After durable, identity-checked Docker exit evidence, synchronize regular files and
then directories bottom-up, including the private output's ancestors. Traversal is
anchored with os.Root, no-follow/nonblocking opens and inode checks; symlinks,
hardlinks, special files and nesting beyond 64 levels fail completion. Directory
entries are read in batches of 128; no file contents are buffered or sent.

The existing atomic/fsynced journal stores the result and completion time without
waiting for network availability or changing any pending report. After ACKs, reports
advance through running/finalizing/terminal. Success requires exit 0, no OOM and
`result: {status: "stored_on_worker", storage_id: "default"}`. Nonzero exit/OOM fail;
output synchronization errors record `result.status: "failed"` and `RESULT_FAILED`.
An already established cancel/timeout keeps its outcome, with the retained partial
output's result status. An interrupted supervisor leaves completion pending for
restart; it never restarts compute. Stopped-before-start attempts retain the existing
terminal path without an output result.

Terminal reports replay unchanged across restart and redelivery; ACK moves them into
existing tombstones and frees the slot. Files/container remain on the worker. Only
default local storage is supported. Kernel fsync calls cannot be interrupted by Go
context cancellation; traversal checks cancellation between entries. Completion runs
after compute has stopped and outside Docker observation deadlines. This relies on
filesystem/device fsync guarantees and a dedicated host with no external output writers;
it is not an immutable snapshot or protection against a compromised host.

## Output listing (8b)

Advertise `jobs.results.read.v1` and `jobs.results.stream.v1` (8c).
At most two scoped listing commands arrive in sync. The supervisor validates their
attempt/job/spec/generation against current state or a durable tombstone and requires
observed exit. At most two independent tasks enumerate or stream and reply, without holding the
journal or delaying compute observation. Old sync responses remain compatible.
Local execute policy gates reads and is reloaded before enumeration and sending;
owner-side disable does not erase access to retained results. Expired commands are
ignored. Read-scoped 403/409 never stop another job; machine 401 triggers revocation.
Pending requests redeliver on subsequent sync, without retrying compute or caching
file contents. Restart retains files/history; API requests themselves remain ephemeral.

All opens stay below the journal's anchored output root and reuse completion's
no-follow/inode/hardlink checks. Relative paths reject traversal, control characters
and backslashes; every directory component is checked. Unsafe entries fail the page.
Pages contain at most 64 entries and reserve JSON envelope space below the API's
16 KiB limit. Enumeration has a two-second budget and constant-size directory reads;
no complete directory sorting or file-content hashing. Metadata versions include
inode/device, size, mode, links and nanosecond modification/change timestamps.

Opaque cursors bind directory metadata, path and attempt plus an entry offset.
Resume rescans only the skipped prefix in native filesystem order with cancellation
checks; a directory change rejects the cursor as RESULT_CHANGED. This is bounded
memory pagination, not a sorted immutable snapshot; very large prefixes can exceed
the enumeration budget. Listing/transfer failure does not alter the compute result.

## Binary download and resume (8c)

File commands use the same attempt/history bindings and anchored no-follow opens as
listing. Only regular, single-link files with the requested metadata version qualify.
Send scoped size/version metadata to obtain a separate upload token; then stream the
selected bytes with exact Content-Length and octet-stream to the same API origin.
Full, open-ended, closed and suffix ranges match the backend's safe-integer arithmetic;
the backend rejects unsatisfiable ranges before granting upload. Empty files send
Content-Length zero. No 100 MiB limit, full-file buffering, temp copy or content hashing.

Control/metrics retain their ten-second HTTP timeout. Binary transfers reuse the same
verified TLS/transport/no-proxy/no-redirect policy with a one-hour context budget.
A one-second watchdog cancels on local policy denial, file metadata changes or thirty
seconds without reader progress, including backpressure while awaiting the API ACK.
Version checks also surround every descriptor read. Kernel filesystem reads/stat may
still block; host writes are not snapshot-isolated and already sent bytes cannot be
retracted. API/browser cancellation and machine/session revocation abort via the relay;
local policy is checked again immediately before upload. Source files are retained.

Two bounded read slots keep compute supervision and other reads independent. After
receiving a grant, never replay that command's upload, including a lost response;
retain its consumed request ID in memory until the original handshake expiry.
Restart does not resume uploads: API requests/grants are ephemeral and single-use.
Resume uses a new owner request with the same file version and a fresh Range. Read
errors do not rewrite compute outcomes; only machine 401 triggers local revocation.
A successful API upload ACK confirms relay completion, not durable browser storage.

## Local input datasets (8d)

Optional worker policy `inputs` maps at most 32 IDs to absolute, normalized directory
paths, for example `"inputs": {"training": "/srv/kladit-datasets/training"}`. IDs use
1–64 ASCII letters/digits/underscore/hyphen, beginning with a letter or digit. Omitted
or empty mapping permits no inputs; null, duplicate keys and malformed paths deny
policy. A job sends only input_id, never a host path. Unknown IDs fail INPUT_NOT_ALLOWED.
Worker defaults/installer permissions do not change; prepare dataset ownership and
read/search access explicitly for the unprivileged worker. Nothing chmods/copies or
uploads datasets. ProtectHome and other existing service restrictions remain active.

Before create and again before start, require an accessible directory with no symlink
in any ancestor. System credential/runtime directories, .ssh paths and overlap with
worker journal/config/token/policy are forbidden. /tmp and /var/tmp are unsupported:
PrivateTmp gives the worker a different namespace from the host Docker daemon.
The journal pins ID, path, device and inode before create, so restart/lost responses
cannot silently rebind another dataset. Policy remapping/removal triggers the existing
local stop flow even during API outages. A replaced directory fails INPUT_CHANGED;
missing/unsafe filesystem paths fail INPUT_UNAVAILABLE, without reflected host paths.

Docker receives one additional `/input:ro`, rprivate, NonRecursive bind. Both mount
profiles are validated during adoption/reconciliation; writable, recursive, foreign or
extra mounts are refused. Submounts are deliberately excluded (see
[Docker recursive mounts](https://docs.docker.com/engine/storage/bind-mounts/#recursive-mounts)).
This avoids relying on kernel-dependent recursive read-only behavior. Owners must
keep dataset paths and content immutable through preparation and execution; checks
are not a filesystem snapshot or protection against an adversarial host/root daemon.
Only directories intentionally classified as task data belong in this allowlist.
Other storage IDs remain explicitly unsupported; secret files are described below.

## Local secret files (8e)

Optional policy `secrets` maps at most 32 IDs to absolute normalized file paths, e.g.
`"secrets": {"api-key": "/srv/kladit-secrets/api-key"}`. Omitted/empty mapping grants
nothing; null/duplicate/invalid profiles fail closed under the existing 64 KiB policy
bound. Jobs carry only unique secret_refs IDs (at most 32). No secret value is fetched
from the API or read, copied or content-hashed by the agent. Prepare task-specific
files owned by kladit-worker with mode 0400 or 0600 in a trusted directory accessible
to that user. Symlinks, hardlinks, devices, FIFOs, directories, other owners and public
permissions are refused. No installer consent or systemd restriction is broadened.

Inputs and secrets reuse pinned-component no-follow opens and the same protected-path
checks: system credentials/runtime, .ssh and worker state/config/token/policy paths
cannot be selected. Dataset roots containing any allowlisted secret source are denied,
including when that secret was not requested. Adding such an overlap to an active
input's policy triggers local stop. Only files intentionally classified as task secrets
belong here; arbitrary copied credentials cannot be classified from metadata alone.

Before create/start, pin each sorted ID/path/device/inode plus its metadata version
(mode/link count/size/mtime/ctime), never a digest of contents, in the existing private
journal. Restart/lost replies preserve bindings and rejected malformed-spec reports.
Remapping, replacement or in-place rotation before start fails instead of rebinding.
Removal/remapping of a selected secret in policy triggers local stop without waiting
for report ACK/API availability. Rotate only after the attempt is drained; the owner
must keep sources immutable during execution. This is not a snapshot or protection
against host/root-daemon compromise, and does not retract bytes already read by a job.

Docker gets only the requested files at `/run/secrets/<id>:ro`, rprivate/nonrecursive.
Profile reconciliation validates every mount against persisted bindings. Values never
enter generated env/argv, reports or the journal. Workloads themselves can print or
copy secrets into output; there is no promise of automatic log/result redaction or
secure erasure. Source files are retained. Nondefault storage and backend re-enrollment reconciliation stay pending.

## Durable CLI drain and resume (8f)

`worker --drain` persists a requested latch under the existing exclusive journal lock
before network/start operations. Normal restarts preserve it. New assignments are
persisted and cancelled without creating/starting containers; current work follows
existing TERM/KILL, identity reconciliation, local completion and terminal reporting.
Unknown/missing/foreign execution remains reserved; no force-clear/reset is provided.
During drain, sync advertises execute_allowed=false and only jobs.execute.v1, removing
result-read/stream capabilities. Existing supervisor shutdown waits for its read tasks;
the replacement process cannot acquire the journal lock before that shutdown finishes.
No new result task starts during drain. Physical jobs.execute policy still gates logs;
keep it enabled to flush tails. Backend owner enablement and metrics are unchanged.

Completion requires no current attempt, no in-flight sync/log/read task, every retained
log spool acknowledged/done, and an authenticated same-generation sync response with
no assignment after execute_allowed=false. Log indexing reuses bounded batches; blocked
or corrupt history cannot certify completion. API outages, missing terminal ACKs and
revocation leave drain incomplete. Interruption returns nonzero and preserves the latch.
A completed drain is fsynced before successful exit; completed normal restarts stay
inactive without contacting the API. Only explicit --resume clears a completed latch;
it refuses requested/incomplete drain, is idempotent after resume, and preserves the
generation/tombstones/results. Resume does not override local policy or owner disable.

Do not run a second supervisor alongside the service: it cannot acquire the lock.
To request drain, configure the existing worker unit's ExecStart override and restart
it (retain the existing policy/config/token/state/socket arguments):

```ini
[Service]
ExecStart=
ExecStart=/usr/local/lib/kladit-agent/kladit-agent worker --token-file /run/kladit-worker/token --drain
```

Use `systemctl edit kladit-worker` and `systemctl restart kladit-worker`; wait for
successful exit and the journal message "Worker drained; reports/logs acknowledged
and backend idle". Restarting the supervisor itself does not kill compute; the drain
supervisor performs controlled stop. For resume, change only --drain to --resume in
the override and start the unit. --check cannot be combined with either mode. No
state-file editing, source deletion, token/generation replacement or force recovery.
Shared-binary scripts use the guarded maintenance protocol below; backend generation
replacement and interrupted host-operation reconciliation remain a separate step.

## Guarded update and removal (8g)

Root update/uninstall scripts share the binary-directory flock (FD 9), then acquire
journal .lock on FD 8. The inherited descriptor is checked by the new binary's internal
`worker --maintenance-check`: root only, expected static kladit-worker UID, private
0700 state directory, single-link 0600 files, matching lock inode, strict bounded
journal and completed durable drain with no current attempt. No credentials/network,
state creation/write or generation reset. The caller retains the same open description
through replacement/removal; the checker never unlocks it, fencing concurrent resume.

Managed worker units must be inactive/failed and retain the default User/StateDirectory
and ExecStart (optionally --drain/--resume). Custom state paths/commands, unsafe units,
partial/missing/corrupt journals and incomplete drain fail before metrics are stopped.
Retained state without a unit still requires the lease/check. This supports the installed
managed profile, not arbitrary independently launched workers or adversarial root hosts.

Run the downloaded bundle's update.sh after drain. It uses its new checker to validate
older installed worker binaries, replaces the binary and managed lifecycle helpers,
rolls those helpers back with the binary on a caught failure, and preserves metrics
policy/token/units/overrides/timer state. It never resumes the worker automatically.
Sources/results and generation remain unchanged. SIGKILL/power loss can interrupt
maintenance; this is not an atomic multi-file transaction or backend recovery protocol.

The refreshed installed uninstall.sh requires --confirm; with a worker it also requires
the completed-drain lease. It disables/removes the worker unit, shared binary/helpers
and machine token. Even --purge retains worker journal/results, worker policy, custom
overrides and the static UID; it never deletes input/secret/storage roots. Reinstalling
or reassociating that retained worker is blocked pending explicit generation/ownership
reconciliation. Do not erase its state/account to bypass the installer. Old installed
uninstallers remain conservative; use the new bundle updater to refresh them first.

## Code and verification

One internal worker package: supervisor in worker_linux.go; assignment/ACK transitions
in state_linux.go; persistence in journal_linux.go; spec/hash validation in spec_linux.go;
Docker HTTP in docker_linux.go, the shared profile builder/validator in
container_profile_linux.go, reconciliation in runner_linux.go; local stop/exit transitions in control_linux.go; bounded spool/collection in logs_linux.go; output durability/terminal validation in
completion_linux.go; local NVIDIA
preflight in gpu_linux.go. No service/repository abstractions or dependencies added. Read-only preflight reuses
the same Unix HTTP client with its own five-second deadline and bounded response.

Tests inject lost create/start replies, restart journals between observations, reject
foreign/missing/created-after-intent containers, preserve pending events and test the
actual container profile/spec boundary. Native CI runs the complete race/vet suite,
starts a real digest-resolved busybox container, checks exit/output, binary stdout/stderr and TERM-ignoring workload escalation, and retains the
existing systemd install/restart/credentials/legacy helper/update/remove checks.
The native image tag is resolved to an immutable digest for the test only; production
specs always require a digest. No tests use the user's connected servers.

Local restricted environments may deny Unix sockets: those tests remain enabled in
native CI, not skipped/weakened. Docker CPU tests and NVIDIA command fixtures do not
prove GPU isolation, every power-loss filesystem case or host-reboot behavior. These
remain explicit integration boundaries for subsequent lifecycle/activation work.
