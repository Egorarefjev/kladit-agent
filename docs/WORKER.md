# Docker worker reference

Wire contracts: [Jobs sync](https://github.com/Egorarefjev/kladit/blob/dev/docs/job-sync.md),
[logs](https://github.com/Egorarefjev/kladit/blob/dev/docs/job-logs.md),
[results](https://github.com/Egorarefjev/kladit/blob/dev/docs/job-results.md).
Reference for local policy, execution, persistence and maintenance. Start with
[installation and diagnostics](../README.md); these details are for advanced
configuration and integration.

## Installation and requirements

`kladit-agent worker` is a separate long-lived systemd unit. Existing metrics policy,
oneshot timer, enrollment and metrics 204 do not change. The normal installer grants
no Docker access. On an existing connected, worker-capable installation:

```sh
sudo sh scripts/worker-install.sh --allow-docker-worker --check
sudo sh scripts/worker-install.sh --allow-docker-worker
```

The check changes nothing. Installation refuses an existing worker user, unit, policy
or state, including remnants of a failed installation. Resolve partial installations
with their retained identity/data before retrying; do not delete the journal or account
to bypass these checks. Installation takes the same binary-directory lock as update
and removal, then refreshes the managed lifecycle helpers before activation. Only the
worker unit gets Docker group membership. The static user has no login/home; systemd LoadCredential delivers a
private token, never an argv/env bearer. Worker directories are 0700, files 0600.

Enable execution only for trusted workloads after checking the intended backend
and host. Backend `JOBS_ENABLED` and owner enablement are independent of installation.
Before each sync, an allowed, non-draining worker now advertises the result of the
existing read-only runtime preflight: Docker access, supported rootful Linux/cgroup
limits and local free-memory/disk thresholds. Denied/draining workers advertise false.
A runtime failure resets readiness on the next sync; success is not cached.
The five-second probe runs in the bounded sync task, so local stop/timeout observations
continue while Docker `/info` is stalled. The CLI `worker --check` runs the runtime
probe; the installer's `--check` only checks installation prerequisites.

Readiness describes local prerequisites, not authorization to start or proof of GPU
suitability. Backend feature flag and owner permission remain separate; every create
and start still checks the current policy, assignment/ACK/start permit, resources and
requested GPU. Activation requires end-to-end checks with the intended backend,
real NVIDIA/AMD hardware and host reboot/recovery. Native CPU Docker tests and mocked
GPU queries cover only part of that boundary. Cancellation/timeout, durable logs,
local completion, result reads, CLI drain and guarded maintenance are implemented.

Rootful Docker socket access grants host-level authority if the worker is compromised.
This profile is for the owner's trusted workloads on a dedicated Linux worker, not
foreign untrusted code or a host sandbox. `PrivateDevices=no` on this worker unit
allows local GPU device inspection; the metrics unit is unchanged. Unit hardening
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
  "gpu_idle_memory_bytes": 0,
  "max_parallel_gpu_jobs": 2
}
```

`max_parallel_gpu_jobs` is optional. Absence means `1`; only an integer in
`1..16` is accepted — explicit `0` and `null` fail closed. It is a local
owner consent only: the server cannot raise it. Parallel use is capped by
the number of unique allowlisted physical GPUs and by `limits`, which stay
per-job limits and a total machine ceiling — never multiplied by the number
of cards or slots. Each launch occupies one physical GPU exclusively.
Parallelism applies only to GPU work in `pinned` and `pool` queues;
Direct and CPU-only launches are supported on v1 workers only. A worker
finishes its current v1 job before upgrading. After the first successful
v2 sync, the API refuses v1 for this generation. The worker persists that
choice across restarts and drain. Reducing the limit to one pauses new GPU
assignments on an upgraded worker. It does not restore CPU scheduling.
Steps of one group stay sequential. See the `sync-v2` contract in
`docs/fixtures/parallel-gpu-v2.json`. `worker --check` reports the effective
`effective_parallel_slots` (clamped to at least 1) after preflight; enabling the field alone does not issue parallel
work until the backend supports `sync-v2`.

Limits, safe integers, unknown fields, duplicate keys and oversized policy fail closed.
At most 16 unique GPU UUIDs are allowed. Idle GPU memory allowance is local and capped
at 1 GiB; default zero. Before create and again immediately before start, require
rootful Linux Docker, cgroup v2 and CPU quota/memory/swap/PID support, host free RAM
at least the job memory limit, free disk and a matching image architecture.
The Docker profile requires CPU at least 10 millis and memory at least 6 MiB;
smaller unsupported limits fail explicitly.

GPU requests must select one explicitly allowlisted UUID. For NVIDIA, fresh bounded two-second
`nvidia-smi` CSV queries check total/used VRAM, zero utilization, disabled display/MIG,
default compute mode and no compute processes on that GPU. Unknown/missing data deny
start. VRAM is a suitability check, not a quota. This cannot prevent another host
process taking the GPU after preflight; dedicate the worker. NVIDIA driver/runtime
behavior still requires a real GPU integration host.

Output storage remains the default local profile. Allowlisted input IDs and secret refs
are supported; other
storage IDs and remote/delete-source destinations fail explicitly; they are never
silently ignored or translated into arbitrary host paths. Public digest-pinned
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
Inspect the image cache before create, pin the resolved image ID, and verify container ID,
image, labels and the effective container resource/security profile before adopting
an existing container. A cache miss starts one background pull per attempt, generation
and digest, owned by the supervisor loop on a separate client bounded by min(5 minutes,
the remaining prepare deadline); ticks, sync and stop observation never block on it. Each
attempt has its own pending pull, cancel, outcome and completed result: cancelling or
settling one attempt never cancels or arms another attempt's pull. The
pull progress stream is parsed line by line with 64 KiB per line and 16 MiB total; an
explicit image denial inside HTTP 200 fails the attempt as IMAGE_UNAVAILABLE, while an
empty, broken, oversized or transient stream retries at most twice, after 2s and 8s,
within preparation and then fails as IMAGE_UNAVAILABLE. A visible cache entry cannot
override an unfinished or failed pull. If the image
is still missing after a successful pull, the attempt fails without another pull.
Pull text never enters reports or logs.
Revocation, cancel, an assignment change, shutdown or the prepare deadline
cancels the pull and discards its stale result; after a restart inspect precedes any
new pull. No automatic container removal.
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
preparation deadline and a fresh local policy/preflight. The GPU reservation is
rechecked immediately before start, excluding the attempt's own reserve exactly once;
a neighbouring attempt reserving the same GPU blocks start, while a different GPU
does not. Before signalling a container, its full ID, image and identity labels are
rechecked against the persisted attempt. Immediately before the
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
restarts and redelivery. Earlier preparation-only terminal journal records are still readable. Files
use an os.Root anchor, no-follow/private regular checks, exclusive retained flock,
file fsync, atomic rename and directory fsync. Each JSON record is capped at 256 KiB,
including the bounded wire spec, local bindings, runtime metadata and pending log chunk.
HTML escaping is disabled for these private JSON files; wire/policy limits are unchanged.
Missing or corrupt state never creates a new generation.
Journal `version` 1 stores only the exclusive `Current` slot 0; `version` 2
is written only while a non-zero slot is active and demotes to 1 when the
last non-zero slot is freed. An older binary rejects a version-2 journal
instead of starting from an empty one; maintenance accepts completed drains
in either version.
Update/uninstall require completed drain and a retained maintenance lease.

## Queue readiness

Jobs sync v1 uses the existing `capabilities` list. A backend that ignores these
strings can continue direct dispatch. Queue dispatch requires support on both sides.
The worker keeps no local waiting queue.

- `jobs.queue.v1` advertises support even while an attempt is active. Drain retains
  only `jobs.execute.v1`.
- `jobs.queue.idle.v1` applies to one sync. Local policy must allow execution,
  runtime preflight must pass, the journal must have space and the current attempt
  must be empty. A lost terminal ACK keeps the attempt current. The worker checks
  capacity again on the first sync after saving that ACK.
- `jobs.queue.history_full.v1` replaces idle when the history reaches 1024
  `.done-` entries or the journal directory reaches 1028 entries in total.
  A directory read error suppresses both signals and produces a local diagnostic.

A normal, non-draining sync additionally advertises exactly one
`jobs.arch.amd64.v1` or `jobs.arch.arm64.v1` capability matching the build
architecture; unsupported architectures advertise none.

The worker checks the same bounds again when accepting a new assignment. Reaching
a limit leaves reports, ACKs, log delivery and result reads available under their
usual permissions. Preserve the journal and reconcile the generation with the
operator before retirement. Deleting history can defeat replay protection.
For `sync-v2`, a late ACK or replayed assignment for an attempt whose terminal
ACK already freed its slot is a no-op: it does not reactivate the completed
attempt or stop the attempt now occupying the slot. A `sync-v2` HTTP `404`
before the first successful v2 response and with no active reserves indicates unavailability: the supervisor falls back
to single-slot `sync` for the rest of that Run, even if a v1 assignment
later becomes active, and durably resets `slot_count` to `1` only while
no slot is active. With any active slot it stays on
`sync-v2` and fails closed; transient `408`/`429`/`503` responses are
retried, not treated as unavailability. A free parallel slot advertises
`slot_ready` only when a fresh capacity probe succeeds, so a failed or
unreliable probe never issues new parallel work.

## Parallel GPU end-to-end verification

The parallel path is verified end-to-end with a real `Run` supervisor, a
stateful fake `sync-v2` backend, a fake Docker engine, synthetic idle
`nvidia-smi` rows, and controlled container exits. The test checks that
two slots run concurrently on distinct physical GPUs, that a candidate
for an occupied GPU or over the fresh remaining budget is not issued,
that a late cancel stops only its addressed slot, that restart preserves
the generation, `slot_count`, and running records without re-starting,
and that drain requires an idle pass over every slot. Synthetic GPUs and
fake Docker do not prove behaviour on real NVIDIA/AMD hardware; real
hardware, Docker, and host reboot/recovery checks remain required before
production use.

Safe rollback stays drain → `worker --maintenance-check` → update.
Older binaries reject a version-2 journal instead of starting from an
empty one, so a downgrade after parallel slots were active requires the
drained state described above, not a state-file edit.

## Pool capacity

`jobs.capacity.v1` is advertised in normal mode. The backend may answer a clean idle
sync with `capacity_requested: true`; the worker then attaches the optional capacity
block to the next suitable idle sync: current policy allows execution, the general
preflight passed and the Current journal is empty. Values come from the request-time
policy snapshot and the host: CPU is `min(policy quota, available processors in
millis)` minus the reserved CPU quotas of active attempts, memory is the smaller of
the policy remainder (limit minus full quotas) and host `MemAvailable` past
`min_free_memory_bytes` minus the not-yet-consumed quota reserve (the full quota
when no reliable measurement exists, so current RSS is not subtracted twice),
timeout the policy maximum. For parallel `sync-v2` the same formula is applied
fresh to each new issuance from one snapshot of reserves and
`accounted_attempt_ids`. `gpus` lists at most 16 allowlisted
NVIDIA/AMD cards that pass the same idle, identity, device, process and ROCm checks the
runner applies before create and start, plus Intel shared cards that require the
explicit `allow_intel_shared_gpu` opt-in and pass the runner's Intel resolution; their
`free_vram_bytes` is always null — never a measured zero — and the block promises no
exclusivity for them. Reserved GPUs are excluded before probing, and different
render nodes/aliases of one physical device are never reported as separate free
cards; an ambiguous physical identity reports none of its aliases. A failing, busy,
duplicated or unverified card is skipped alone
while CPU and the remaining reliable cards stay; all probes share one deadline inside
the sync task.
Unreliable CPU/RAM data or no room inside the 16 KiB request bound skips the whole
block. The flag is decided per response, never persisted and resets on delivery errors
and drain. Building the block runs inside the bounded sync task and never delays ACKs,
cancellations or local stops. The block carries no policy details, paths or input
identifiers and never replaces the per-job preflight: the worker rechecks every card
immediately before create and start. Fixture tests cover the probes; hardware
verification is still required as described in [Verification limits](#verification-limits).

## Cancellation and runtime timeout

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
running/finalizing/terminal reports advance in order. Natural exits proceed through finalizing and local completion. Stopped
containers/output are kept.

Stopping the supervisor itself releases the journal lock and preserves its state;
it does not kill a workload merely for a service restart. Local timeout needs a running
supervisor and responsive Docker: this is not a host-independent execution guarantee.

## Bounded log delivery

Requires the compatible application log API and its database migration.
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
second. Retry/backoff is tracked per attempt, so one attempt's transient/429
failure does not delay another attempt's upload. Local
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

## Local output completion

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

## Output listing

Advertise `jobs.results.read.v1` and `jobs.results.stream.v1`.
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

## Binary download and resume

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

## Local input datasets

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

## Local secret files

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
secure erasure. Source files are retained. Nondefault storage is unsupported; retained worker identity still requires
explicit reconciliation before re-enrollment.

## Durable CLI drain and resume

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
generation, `slot_count`, tombstones and results. Resume does not override local
policy or owner disable. Drain completion also requires an idle sync for every
slot in one pass; a single slot's idle response never certifies the backend
as idle.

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

## Guarded update and removal

Root update/uninstall scripts share the binary-directory flock (FD 9), then acquire
journal .lock on FD 8. The inherited descriptor is checked by the new binary's internal
`worker --maintenance-check`: root only, expected static kladit-worker UID, private
0700 state directory, single-link 0600 files, matching lock inode, strict bounded
journal, a `slot_count` in `1..16`, and completed durable drain with no current
attempt. No credentials/network,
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
reconciliation. Do not erase its state/account to bypass the installer. If the installed
uninstaller predates worker support, use a trusted new bundle's updater after drain
to refresh the helpers before removal.

## Verification limits

Before enabling production workloads, verify the intended backend, NVIDIA hardware
and host reboot/recovery. CPU Docker tests and NVIDIA fixtures do not establish GPU
isolation or every power-loss filesystem case. Pool capacity GPU probing is verified
with fixtures only as well: confirm allowlist filtering, busy/duplicate/unknown-memory
skips, the AMD ROCm gate, the Intel shared null-VRAM entry and the shared probe
deadline on a real NVIDIA/AMD/Intel host before relying on the block. Development and
CI checks are documented in [DEVELOPMENT.md](DEVELOPMENT.md#проверки).

## AMD jobs and per-attempt measurements

For the combined AMD release, allowlist the canonical `AMD-` hardware identity
shown in telemetry (16 lowercase hex digits from amdgpu `unique_id`). Cards without
a nonzero, unique identity can be monitored but cannot execute Jobs. The host and
image must support ROCm for that exact GPU; monitoring is not a ROCm compatibility
check. Intel uses a separate explicit shared-device opt-in; see [Intel support](GPU_SUPPORT.md#intel-i915-and-xe).

Install AMD-SMI with library version 27.0.0 or newer on the host, with `amd-smi`
on the worker's PATH. Earlier libraries can incorrectly hide compute processes
owned by other users. The worker refuses unknown/unsupported output and never
assumes that missing process data means idle. GPU utilization, free VRAM and
processes are checked before create and again before spending a start permit.
Only non-partitioned, display-disabled devices are eligible; dedicate the host
because preflight cannot prevent an external process starting afterwards.

Give the worker account access to the host's actual render/KFD groups through an
operator-owned systemd override (`SupplementaryGroups=docker render video` only
where those names own the devices), then restart the idle worker. Do not change
the metrics service's permissions. Missing access fails closed. Container groups
are derived numerically from the pinned root-owned character devices, not from
names in the image. Exactly `/dev/kfd` and the selected `/dev/dri/renderD…` are
passed with read/write access; no whole `/dev/dri`, privileged mode, host IPC or
seccomp relaxation. Device metadata is saved before create and checked again
before start and during recovery. Replaced/ambiguous bindings request a safe stop.
ROCm visibility environment belongs to the worker; user overrides are rejected.

The backend must support AMD identities and `jobs.gpu.amd.v1` before deploying
this agent. AMD monitoring and execution belong to one release. Hardware tests
listed in [GPU support](GPU_SUPPORT.md) remain a release requirement.

With a backend acknowledging `jobs.telemetry.v1`, the worker samples Docker stats
for the exact running container. CPU is measured in cores, memory used is
cgroup-v2 usage minus inactive-file cache, memory limit is Docker's limit.
Unavailable values are null. It checks policy and container identity before and
after stats, limits the probe to three seconds, and runs it outside the local stop
observer. Samples do not enter the durable lifecycle event journal. The backend
keeps only the latest fresh sample, and the UI labels stale/finished samples;
there is no resource history or exact-peak measurement. GPU load remains card
telemetry until reliable task-process attribution is implemented.
