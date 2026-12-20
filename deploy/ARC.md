# ARC attachment to warm builders

The optional ARC builder image includes the official GitHub runner,
`nix-fast-build`, `iets` and `rsync` on the job PATH. The ordinary image runs a thin `distributed-nix arc-client` in each ARC runner pod.
ARC supplies its normal JIT configuration; the client reserves one builder over
an authenticated bidirectional gRPC stream before sending that configuration.
`builders.runnerSlots` controls concurrent jobs per builder (default: one).
Clients try ready builders in a rotated order, first looking for a builder
with no attachments. Occupied builders return the next limit to try. The
client takes the lowest offer and the builder checks it again atomically.
Full or unavailable builders skip the remaining rounds.
Slow endpoints get a second chance after responsive ones. The builder
enforces its slot count even if several clients arrive together.

Set `DISTRIBUTED_NIX_RUNNER_POOL` on each ARC client to its scale set
name (up to 64 letters, digits or hyphens). With a pool name, builders
prefer fewer waiting listeners for the same pool, then fewer attachments
overall. Without it they count all attachments. A runner counts as waiting
until `Runner.Worker` is visible in its cgroup. ARC can request a replacement
before the worker starts. If every builder reports a listening runner in
that pool, the client checks once more after 1.5 seconds before choosing
where to place the extra listener. Missing process information only affects
the preference. GitHub assigns work to listeners, and each job samples
resources when it starts.

For a scale set dedicated to full CI builds, set
`DISTRIBUTED_NIX_RUNNER_PREFER_CI=true` on its ARC clients. Before sending JIT
credentials, the client queries all builders concurrently. Each uses the
default evaluator budget to estimate its worker count and whether one build
can run alongside it. The client weights the worker count twice when both
stages fit. It breaks ties by fewer attachments and then more idle CPUs.
Queries hold no slots. If a standby in the same pool blocks a preferred
builder, the client tries equally capable peers immediately. Before accepting
a lower score, it waits 1.5 seconds and samples all builders once more.
A competing attachment can invalidate a sample. The ordinary placement
policy handles unavailable builders and insufficient capacity. Final job
admission measures headroom again. A listener can sit idle between sampling and job
assignment, so this is a preference.

Set `builders.drainSeconds` to give active GitHub jobs time to finish during
a controlled builder shutdown. This adds that many seconds to Kubernetes'
60-second termination grace period. Zero disables draining. A terminating
builder refuses new attachments and waits for observed workers and their
cleanup, up to the configured deadline. Idle listeners alone require only
two quiet seconds. Drain applies to builders already running this version.
An assignment still in transit, a client disconnect, a node failure or a
forced shutdown can still interrupt a job.

Additional ARC pods wait for capacity. Size ARC's maximum runner count against
`builders.replicas * builders.runnerSlots`; attachment pods do not add capacity.
Concurrent jobs have separate workspaces, Nix daemons, root leases and cgroups,
and share the builder's Nix database, package paths and compute resources.

All job execution happens in the builder pod. The shared package collection and
each builder's SQLite database and workspace live on its PVC. Git caching is
external to the builders; use a shared Git service if CI needs a mirror.
Neither component mounts a host store. ARC clients need only a ConfigMap,
Secret and small emptyDir; they run without privileges as UID 1001.

Set `builders.image` to the ARC image, provide builder-specific Nix daemon
settings in `builders.extraNixConfig`, and allow the client namespace and pod
selector in `arcClients`. The ConfigMap file `/etc/distributed-nix/arc-client.json`
has `builders` (individual builder DNS names with port 9840) and `token_file`.
Mount the pool's authentication token at that path. Set
`DISTRIBUTED_NIX_POD_UID` from the client pod's metadata.uid. Configure ARC's
runner container command as `/bin/distributed-nix arc-client` and provide a
writable emptyDir at `/run/distributed-nix-arc-client`, and set `HOME` to it.

The backend executes only the image's fixed GitHub runner program, as UID 1001.
It creates a native Nix daemon for that job. Both enter a child cgroup of the
builder container; builds and detached descendants inherit it. Completion or
RPC disconnection kills this cgroup and waits for the kernel's `populated 0`
event before deleting the workspace and releasing the slot. Failed cleanup
poisons the slot and fails the pod's health probe. This requires Linux cgroup v2
with `cgroup.kill` support; no CPU or memory limit is introduced by these groups.

Job-specific Nix root leases remain held by the daemon even between Nix client
connections. Online GC can retire those roots only after the job's processes
release their flock leases. The warm pod's administrative daemon has its own
lease, separate from job roots.

Attempt IDs are recorded durably before execution. The client never retries on
another builder after sending JIT credentials: ambiguous network failure ends
that attachment, and ARC can replace it through its normal runner lifecycle.
This is not a cross-node exactly-once execution claim. Keepalive timeouts detect
external network failure; they never authorize reuse of a dirty local slot.

The RPC token grants runner submission and pool administration. Keep it out of
job environments. NetworkPolicy restricts access, but gRPC itself uses plaintext
on the private pod network. A builder is a privileged trusted CI execution
boundary, not an isolation boundary for hostile tenants.

## Dynamic CI capacity

The ARC listener puts the builder's Rust entry points for `nix` and
`nix-fast-build` on the job PATH. Each job addresses its own native daemon
through `NIX_DAEMON_SOCKET_PATH`. The administrative daemon and ordinary
builder image retain their regular PATH.

For local builds, `nix-fast-build` uses `iets eval-jobs` in single-process mode
and streams checks into the native Nix client. The number of clients defaults
to the available parallelism. `--max-jobs` controls that outer queue.
`--eval-workers` is a ceiling subject to capacity and the configured worker
limit. Custom `--nix` and `--nix-eval-jobs` commands take precedence. An
explicit `--eval-max-memory-size` leaves the choice of evaluator to
`nix-fast-build`. Remote invocations retain their own settings.

Each check first attempts a local realisation with substitution, remote
builders and new local builds disabled. This still creates the requested
output links. Misses, direct `nix build`, `nix flake check`, `nix print-dev-env`
and shell startup take a job and core allocation. `nix eval` reserves a single
slot. Explicit Nix job or core flags pass through. The launch reservation
ends when `nix develop`, `nix shell` or `nix run` hands off to the payload.

Use `distributed-nix develop .#ci --command PROGRAM [ARGS...]` to run a
command in a flake shell with `iets nix develop`. The launcher sizes
parallelism from the same job and core allocation, capped by the configured
worker count. It passes the program its arguments directly and returns its
exit status. ARC gives each job a separate iets cache under its workspace.

Admission samples CPU affinity and idle ticks, available memory and full
memory pressure. It also checks the job's cgroup v2 ancestors for CPU quotas
and usage, memory limits, reclaimable inactive file pages and pressure.
Other workloads, including VMs on the host, affect these measurements.

- Leave one eighth of RAM free up to 5 GiB and pause at 1% full memory PSI
  over ten seconds. Allow 2 GiB per build job. Each evaluator reserves its
  configured base plus 256 MiB per worker, less the RSS already measured.
- Queued builds take available capacity in arrival order. Local hits can
  still complete immediately. Canceling a build releases its queue position.
- Clients share file locks under `/tmp/distributed-nix-ci-<uid>`. A new
  reservation counts against idle CPU for its first second. The kernel
  releases locks on exit. The next client removes stale reservations.
- Queued clients resample, report progress every 15 seconds and time out
  after ten minutes. Running commands retain their settings. These are
  admission estimates. Tools can ignore `NIX_BUILD_CORES`.

### Reusing evaluated checks

`distributed-nix ci` runs the same build pipeline with optional plan reuse.
Outside the ARC image, put Nix, nix-fast-build 1.4 and iets 0.4.1 on PATH.
Projects can import [ci-tools.nix](ci-tools.nix) from the pinned builder
revision. Its `packages pkgs` attribute supplies both packages. Its `bootstrap`
attribute provides the hash-checked evaluator file for preparing the tools
before nixpkgs is loaded. Install that file with executable permissions.

For a single source, start with the following command.

```sh
distributed-nix ci --flake .#checks.x86_64-linux
```

A cacheable plan requires immutable sources. Pin the source paths for the
duration of the job and restore the plan only from trusted cache scopes.
The checksum detects corruption and configuration changes. It does not
authenticate the creator of a plan.

```sh
distributed-nix ci --config checks.json --plan "$work/ci-plan.json" \
  --flake "path:$full#checks.x86_64-linux" \
  --base-flake "path:$base#checks.x86_64-linux"
```

In this example, the full tree supplies `app`, while the remaining checks
use a tree that excludes files read only by `app`.

```json
{
  "workers": 6,
  "evalMemoryMiB": 3584,
  "baseMemoryMiB": 6656,
  "selectedChecks": ["app"],
  "requiredChecks": ["tests"],
  "singleCoreChecks": ["app"]
}
```

Omit both `--base-flake` and `selectedChecks` for one tree. Check names are
top-level attributes. Every selected or required check must exist. One-core
checks can run up to four jobs. Defaults are six workers and 8704 MiB per
evaluation group. The optional JSON environment variable
`DISTRIBUTED_NIX_CI_CONFIG` sets defaults for local invocations without a file.
Size memory budgets from observed peak RSS.

When both groups need evaluation, the client can split the worker ceiling
between them. This requires at least four available workers and enough free
memory for both groups plus a 2 GiB build slot after reservations. Each group
checks capacity again on admission. With less headroom the groups run in
sequence. A failed evaluation stops its sibling and leaves the previous
plan intact.

Restored derivations are rooted before use. Missing paths are re-evaluated.
A full-tree change discards the selected checks. A base change, invalid plan
or incompatible policy requires fresh evaluation. Every check still reaches
Nix. Only a successful evaluation can replace the plan.
