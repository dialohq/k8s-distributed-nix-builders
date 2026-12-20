# k8s-distributed-nix-builders

A shared Nix package collection for Kubernetes, with private native Nix databases for each warm builder. Rust coordinates publication and online GC; a C ABI wrapper calls native Nix C++ store operations. Ordinary `nix build` commands run inside builder pods.

## Install with Helm

The image and chart are public; no registry credentials are required. Ensure the
nodes meet the [kernel and storage requirements](#requirements-and-current-boundaries).

```sh
helm upgrade --install nix-builders \
  oci://ghcr.io/dialohq/charts/k8s-distributed-nix-builders --version 0.4.21 \
  --namespace nix-builders --create-namespace \
  --set store.storageClass=YOUR_BLOCK_STORAGE_CLASS \
  --set builders.storageClass=YOUR_BLOCK_STORAGE_CLASS
helm test nix-builders --namespace nix-builders
kubectl exec -n nix-builders -it nix-builders-nix-builder-0 -- nix --version
```

To build from source, use `nix build .#image`, load/publish the image to your cluster, and install `./deploy/chart` with the corresponding `image.repository` and `image.tag`. Package the chart with `helm package deploy/chart`. For GitOps, create a Secret containing a 32–256 byte `token` key and set `auth.existingSecret` to its name; otherwise Helm generates and preserves the token on upgrade. Never commit a real token in values files.

The chart creates one store StatefulSet, a three-member warm builder StatefulSet, Services, a NetworkPolicy, and PVCs. Kubernetes schedules pods using the requests in [values.yaml](deploy/chart/values.yaml). Builders adjust job memory budgets at runtime.

## Architecture

```mermaid
flowchart LR
  A[Native Nix clients] --> B[Builder pods: native daemon + private SQLite PVC]
  B -->|gRPC: placement, publication and GC| S[Store pod: coordinator + kernel NFS]
  B -->|One build per active derivation and peer transfers| B
  B -->|Read-only NFS| P[Shared package collection PVC]
  S --> P
```

Each builder retains its own writable store, SQLite database, admission journal, and recovery state. Completed outputs are copied once to the shared collection using native Nix transfer streams over gRPC. Peers register their metadata and bind-mount shared paths into their local store view. After publication, builders reclaim matching local package directories and large files and replace them with read-only mounts of the shared copy. Live job/client roots and the runtime closure protect files still in use. Tiny standalone files and symlinks remain local, as do nondeterministic local variants that differ from the shared package. A durable relocation record finishes interrupted moves before clients can reconnect. Startup restores each distinct store path from the admission index without replaying completed publication batches or rewriting valid Nix metadata. Only interrupted admissions or missing shared metadata require journal replay. SQLite files never live on NFS. Builds execute inside the builder pod; no host Nix installation, host store mount, SSH transport, host daemon, or Kubernetes API access is required.

After GC, a builder remembers the IDs of committed publications whose entire path set survived compaction. Bootstrap skips these IDs across restarts. Recovery uses the compacted journal to restore paths and native metadata. A later collection that drops any member invalidates that publication's ID.

The startup probe allows 20 minutes for the first successful metadata admission or full readiness. Each successful admission resets the 20-minute liveness deadline until bootstrap finishes. Only full recovery makes a builder ready to accept new jobs.

The `distributed-nix pod` Rust supervisor owns startup, readiness and child shutdown.
Mounts use Linux syscalls; kernel NFSD uses its control filesystem; runtime seeding
calls native Nix through the C ABI. Native operations run in isolated child processes
so blocking Nix work can be cancelled safely. Standard `nfs-utils` authorization and
recovery daemons remain; `exportfs` prepares their export table. Tini only reaps orphan
processes as PID 1. There is no shell entrypoint.

The store pod serves NFSv4 using Linux kernel NFSD in its own network namespace and coordinates online GC. Standard `nfs-utils` helpers handle export authorization and persistent client recovery; file I/O runs in the kernel. Client recovery state lives on the store PVC. No userspace NFS server or alternative backend is included. It never deletes shared files before every configured participant acknowledges safe retirement. Kubernetes Service DNS supplies stable addresses. PVCs survive pod replacement and Helm uninstall. See [ONLINE_GC.md](ONLINE_GC.md), [ADMISSIONS.md](ADMISSIONS.md), and the [concurrency audit](RACES.md).

## Scheduling builds

The daemon uses a Nix 2.33.6 build hook on pools with at least two builders.
This works with ordinary Nix clients, including the ARC image. Nix evaluates
the graph, substitutes paths and resolves inputs. Local cache hits make no
scheduling requests. Each eligible miss is a separate scheduling decision.
The store pod keeps a short-lived assignment per derivation. An active build
can have several subscribers, including clients on different builders.

The scheduler checks for registered outputs on peers before spending a CPU
slot. It favors the local worker when it has room. Otherwise it checks idle
cores, free memory, cgroup limits and memory pressure across ready peers.
The selected builder rechecks capacity and reserves it before starting work.
If another request took the slot, Nix releases its output locks and retries
placement. If Nix has a local slot and both builders can offer the same
number of cores, new work stays local.
Transfers use authenticated, export-only Nix endpoints to copy missing inputs
and return results. A successful build requires valid outputs on the caller.
Publication and relocation continue independently.

Use `--builders ''` to stay local. For a remote-only request use
`--max-jobs 0` with the hook enabled. Nix retries busy slots and output
locks at one-second intervals. Builtins, impure builds, unknown output paths,
foreign systems and required features stay with native Nix. The image
uses the configured pool as the remote backend. The hook does not parse a
custom machine list.

Before acceptance, an unavailable coordinator leaves the job with Nix.
After acceptance, each caller has its own timeout and cancellation scope.
The last subscriber leaving cancels the worker cgroup. If a worker crashes,
the hook tries one replacement on a separate peer that holds no subscriber
locks for that derivation. It can wait up to 30 seconds for spare capacity,
within the original build and silence timeouts. Derivation errors and OOM
kills return directly. The worker logs the derivation and exit status on
interruption even when the replacement succeeds. Assignments are in memory.
A partition or coordinator restart can cause duplicate work.

### Job budgets

Each builder keeps its services and its jobs in separate cgroup v2 branches
inside the container. Each remote build and each ARC attachment has a job
cgroup. An ARC job includes its private Nix daemon and local builds. The
ordinary shared Nix daemon belongs to the service branch.

Every 250 ms the builder samples available host memory and the limits and
usage of its ancestors. It leaves one eighth of RAM free, up to 5 GiB.
Active jobs keep their resident memory and share the remaining space.
When the free reserve falls short, the controller reduces soft budgets in
proportion to resident use. Idle listeners keep 128 MiB of extra room.
After a worker starts, its runner retains an active share through cleanup.
The next sample redistributes that share when the job cgroup disappears.
The kernel can throttle a job above its soft budget. The pool and individual
jobs also have hard ceilings with half the reserve. The controller gives
existing allocations room to contract when another workload grows.

The kernel kills an out-of-memory job as a unit. A remote build reports
that failure to its subscribers. The controller leaves CPU quotas unchanged
and uses CPU weights of 100 for active jobs and 10 for idle listeners.
Admission and remote placement pause new reservations if jobs stall on
memory for at least 1% of the current scheduling sample. The host and
ancestor cgroups retain a separate 1% guard on the ten-second average of
full memory pressure.

## Requirements and current boundaries

- Linux x86-64 nodes with kernel NFS client and server support (`nfs` and `nfsd` modules loaded; Linux 5.8 or newer), privileged pods, and mount namespace support. This is ordinary Kubernetes, but not compatible with a restricted Pod Security policy.
- RWO PVCs backed by local/block POSIX filesystems such as ext4 or XFS. Kernel NFS requires an exportable filesystem; container overlay filesystems and NFS-backed metadata PVCs are unsuitable. Choose storage that fences old writers when moving a PVC.
- For large unpacked sources, set `builders.ephemeralBuilds=true` to place Nix build directories on a disk-backed `emptyDir`. Set `builders.resources.requests.ephemeral-storage` for expected scratch use, including concurrent builds. Nix outputs, the database and ARC workspaces stay on the PVC. Pod replacement discards scratch files. Existing PVC scratch files stay hidden under the mount until this option is disabled.
- Trusted builders and a trusted cluster network. RPC has bearer authentication; TLS is not implemented. The chart restricts incoming RPC/NFS to its pods when the CNI enforces NetworkPolicy. NFS uses AUTH_SYS.
- Pool membership is chosen at installation and recorded on each PVC. Resizing an existing pool is deliberately rejected until a retirement protocol exists. Missing participants prevent GC. Do not force-delete a pod whose old process may still be running.
- Roots acquired through a builder remain pinned for that pod's lifetime. Replacing the pod retires those pins after surviving leases close, while keeping its database and cache. This is conservative, not per-job reclamation.
- A single store pod is a storage availability dependency. Pod replacement recovers its PVC; this is not a highly available NFS service.
- Builders require cgroup v2 with CPU and memory controller delegation, `cgroup.kill` for worker cleanup and a runtime that supports exec probes after the container init moves into a child cgroup. Nix is pinned to **2.33.6** for the C++ API and hook protocol.
- Each [ARC client](deploy/ARC.md) reserves one slot on one warm builder. Scale listeners and build concurrency independently within the fixed pool.

Conflicting content-addressed realisations remain errors and retain their pending roots. Unrelated outputs continue publishing. Startup reports and defers conflicting shared publication batches while admitting compatible batches, so a retained local result does not prevent the builder from becoming ready. The deferred batches remain available for a later retry. The system does not resolve nondeterministic build outputs.

## Build and test

```sh
nix build
nix flake check
nix develop -c cargo test
sudo nix develop -c cargo test --test admissions mounted_paths -- --ignored --nocapture
helm lint deploy/chart
python3 deploy/e2e.py --namespace nix-builders --release nix-builders
```

Native tests cover publication retry, authentication, bounded transfer streams, admission recovery, GC barriers, and real Nix stores. The deployment test uses a disposable Helm installation and exercises native builds, shared reuse, pod replacement, and online collection. Do not run its failure injection against a busy production pool.
