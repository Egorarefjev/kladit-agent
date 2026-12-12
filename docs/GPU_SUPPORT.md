# GPU support and per-attempt telemetry

This describes the target AMD release and its implementation boundaries. AMD
monitoring and AMD Jobs ship together. Intermediate development branches do not
constitute a supported AMD release. Intel support is independently gated by the shared-device capability described below.

## Identity and compatibility

- Existing NVIDIA UUIDs and metric fields remain unchanged.
- AMD identity is `AMD-` followed by the hardware `unique_id` in canonical
  hexadecimal form. Do not use a DRM index or PCI address as a hardware UUID.
- Missing/zero/duplicate hardware identities permit live monitoring only. They
  must not bind history, temperature alerts or job assignments to an arbitrary card.
- Backend accepts AMD identities before any agent that sends them is deployed.
  Old agents remain valid; old backends must not receive the new identities.
- Device identity, display name and eligibility to execute Jobs are separate
  properties. A monitored card is not automatically a runnable GPU.

## AMD monitoring

Read amdgpu sysfs attributes for utilization, VRAM bytes and temperature. Missing
or malformed readings remain null. A missing driver or a failed device must not
break other cards or CPU/RAM/disk metrics. Convert millidegrees to Celsius.
Product names are not available on every card; a PCI device identifier may be
shown as a fallback without claiming a marketing model name.

Source: https://docs.kernel.org/gpu/amdgpu/driver-misc.html

## AMD execution

The implementation requires:

- Explicit local GPU allowlisting and a distinct advertised AMD execution
  capability; backend and UI must not dispatch AMD jobs to legacy workers.
- AMD-SMI library 27.0.0+ on the worker PATH for trustworthy cross-user process checks.
- ROCm-compatible host driver and workload image. Do not promise support for
  every AMD model simply because sysfs monitoring is available.
- Fresh checks of the selected hardware identity, VRAM, utilization and active
  compute processes before create and again immediately before start.
- Access to `/dev/kfd` and only the selected render node; no blanket `/dev/dri`,
  privileged mode, host IPC or disabled seccomp as a default.
- Persisted device bindings, exact container-profile verification and identity
  reconciliation after restart. A changed or ambiguous device must fail closed.
- Worker-owned ROCm visibility environment; user environment must not expand
  device selection. Environment variables alone are not device isolation.
- The existing ACK/start-permit, start-intent barrier, cancellation, timeout,
  drain, logs, secrets and output guarantees apply unchanged.

Source: https://rocm.docs.amd.com/projects/install-on-linux/en/docs-7.2.1/how-to/docker.html

## Resources of an individual attempt

Use Docker Engine stats for the full identity-checked container, including its
child processes. Bind samples to server, worker generation, attempt, spec hash
and container ID. Never accept a user-supplied arbitrary container ID.

CPU is expressed in CPU cores (one fully busy core = 1.0; values above 1.0 are
valid). RAM includes used/limit bytes with documented cache treatment. Missing
first CPU deltas, counter resets and unavailable stats remain unavailable, not
zero. Every sample carries collection time; stale samples must be labelled stale.

Collection and delivery must be bounded, cancellable and independent of durable
lifecycle reporting. Dropping an obsolete telemetry sample is preferable to
blocking cancellation, ACK or journal progress. Do not put periodic samples in
the lifecycle event sequence or claim that sampled maxima are exact peaks.

GPU memory/utilization is attributed to a task only when the provider can bind
it to that container's processes. Whole-card utilization may be shown as device
context, but must not be labelled as the task's measured usage.

Source: https://docs.docker.com/reference/api/engine/version/v1.49/

## Release verification

Before calling the AMD release ready, verify on rented supported hardware:

1. Metrics, missing sensors and stable identity across worker restarts.
2. A real ROCm workload, correct output and device visibility inside the container.
3. Denial of non-allowlisted devices and preservation of container restrictions.
4. Cancellation, timeout, lost create/start replies, offline recovery and drain.
5. Task CPU/RAM telemetry, stale/offline states and completion summaries.
6. NVIDIA regression checks; mixed-vendor checks where such a host is available.

Fixtures and native CPU Docker CI are required but do not replace these hardware
checks. No release tags or production deployment are part of intermediate PRs.

## Intel: i915 and xe

Discovery reads Intel vendor `0x8086` PCI functions bound to `i915` or `xe` through
DRM sysfs. This includes integrated graphics and discrete Arc/Data Center GPUs;
discovery is not a claim that a particular GPU supports a particular compute image.
No external Intel utility, daemon, CGO library or new service privilege is required.
Model display falls back to the PCI vendor/device ID; sysfs does not universally
provide a marketing model name.

Identity is `INTEL-PCI-<domain>-<bus>-<device>-<function>-<device ID>-<subsystem
vendor>-<subsystem device>-<revision>`, with lowercase fixed-width hex fields.
`identity_kind: "pci"` explicitly denotes a **server-local PCI function**, not a
hardware UUID/serial. It survives DRM card/render index changes and separates
identical models in different slots. PCI topology changes change identity; replacing
identical hardware in the same slot cannot be detected from this tuple. Review
allowlists and history when replacing/reconfiguring hardware. An incomplete or
ambiguous identity permits live monitoring only, never automatic assignment.

Memory uses the read-only DRM memory-region queries (`DRM_IOCTL_I915_QUERY`,
`DRM_I915_QUERY_MEMORY_REGIONS`; `DRM_IOCTL_XE_DEVICE_QUERY`, MEM_REGIONS).
Only DEVICE/VRAM-class regions contribute to dedicated VRAM, summed over tiles.
System-memory regions are never reported as VRAM. `memory_kind` is `shared`,
`dedicated` or `unknown`; failed/inaccessible queries are unknown with null counters.
Both i915 and Xe report only total VRAM here; used bytes remain null. Without
CAP_PERFMON/CAP_SYS_ADMIN the kernel can hide usage while the query succeeds:
Xe can return zero used even for busy VRAM. Query success and zero do not prove
that the counter is available. The agent does not yet verify counter availability,
and adds no capability to obtain it.

Queries require existing access to the verified render node. The metrics service's
`DevicePolicy=closed` remains unchanged; a default installation can discover a GPU
and read public sysfs sensors while DRM memory remains unknown. Administrators may
explicitly grant the metrics service access to an individual node via a reviewed
systemd override and its non-root device group. Such access is also an ability to
submit GPU operations, not a pure telemetry permission; Kladit does not grant it
automatically. Recheck overrides after node renumbering. The Docker worker's group
access is configured independently. No CPU/RAM telemetry permission implies DRM access.

Temperature comes only from the GPU's own matching hwmon device (i915 temp1,
xe temp2 package temperature), millidegrees converted to Celsius. Missing/malformed
sensors stay null. Whole-card utilization is unavailable in this implementation:
there is no universal unprivileged sysfs counter. PMU/perf, privileged debugfs,
per-process fdinfo and GPU frequency are not substituted for whole-card activity.

### Intel Jobs: explicit shared-device profile

1. Update Kladit backend/frontend before the agent; old backends reject new metric
   fields/identities. Old agents and NVIDIA/AMD/CPU-only policies remain valid.
2. In the separate worker policy, add the selected Intel PCI identity to `gpus`
   and explicitly set `"allow_intel_shared_gpu": true`. It defaults to false.
   The worker then advertises `jobs.gpu.intel.shared.v1`; both create and start
   permits require it. Configure access to the selected render node for the
   worker account separately, using the node's existing non-root group.
3. Set `min_vram_bytes: 0` for integrated graphics or unavailable memory accounting.
   This explicitly skips the VRAM headroom check, without reporting/reserving any
   VRAM. A positive value requires trustworthy dedicated total/used counters.
   Since used bytes remain unavailable for both i915 and Xe, positive Intel
   requirements currently fail closed with `GPU_STATE_UNKNOWN`.
4. Use a digest-pinned image with compatible Intel Graphics Compute Runtime
   (Level Zero/OpenCL) and SYCL runtime/compiler if the workload requires it.
   Host kernel driver, GPU and image runtime must be mutually compatible.

The shared profile does **not** prove idle state or exclude other host processes.
The local opt-in is required precisely because the existing dedicated NVIDIA/AMD
idle checks cannot be reproduced without extra privileges/dependencies. A positive
VRAM check is an estimate, never a reservation. Active display connectors are
rejected; headless iGPU is eligible. No hardware partitioning is promised.

Before create and start, resolve the identity afresh, verify both DRM-to-PCI links,
`/sys/dev/char` mapping, root-owned non-symlink character node, major/minor,
inode/device/GID fingerprint and persisted binding. Changed mappings stop execution
on reconciliation. Containers receive **only** the selected render node with `rw`
access and its non-root GID: no primary card node, `/dev/kfd`, whole `/dev/dri`,
privileged mode, host IPC or relaxed seccomp. Level Zero/SYCL visibility settings
are worker-owned; device cgroups provide the node access boundary. Multi-tile
hardware under one render node is one selectable GPU, not individually isolated
tiles. Peer/multi-node workloads requiring more devices are outside this profile.
Existing fencing, ACK/start permit, start intent, recovery, cancellation, drain,
limits and task CPU/RAM telemetry remain in force. No Intel task GPU usage is
reported; whole-card context is never passed off as task attribution.

Sources:
- https://docs.kernel.org/gpu/driver-uapi.html
- https://www.kernel.org/doc/Documentation/ABI/testing/sysfs-driver-intel-xe-hwmon
- https://github.com/torvalds/linux/blob/master/drivers/gpu/drm/i915/i915_query.c
- https://github.com/intel/compute-runtime
- https://github.com/intel/containers

### Rented Intel host smoke check (hardware support remains unconfirmed)

- Record kernel, driver, GPU PCI IDs and image digest. Compare discovery with
  `lspci -nnk`/sysfs; verify two cards and mixed vendors where available.
- Check identities across service restart/DRM renumbering. Compare available DRM
  memory and hwmon counters; shared RAM and missing readings must stay absent.
- Opt in locally, allowlist one headless GPU, use a compatible compute image and
  `min_vram_bytes: 0`; run `sycl-ls`/a small real Level Zero or OpenCL computation.
  Verify output and that only the selected render node is present/accessible.
- Reject another GPU, changed node mapping, missing group permissions, removed
  allowlist and absent Intel opt-in. Verify positive VRAM requirements are refused
  for both i915 and Xe, including Xe queries returning zero used. Verify no
  primary node, kfd, privileged or extra device access.
- Check CPU/RAM task telemetry, cancel/timeout, drain/resume, worker restart and
  ambiguous Docker start/create recovery; run CPU/NVIDIA/AMD regressions.

Fixtures, cross-builds and CPU Docker CI do not confirm Intel hardware behavior.
No release/tag is authorized by these PRs; deploy the two repositories together
in the order above only after real hardware validation.
