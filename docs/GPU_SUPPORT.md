# GPU support and per-attempt telemetry

This describes the target AMD release and its implementation boundaries. AMD
monitoring and AMD Jobs ship together. Intermediate development branches do not
constitute a supported AMD release. Intel follows after AMD; its availability
must be advertised independently.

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
