//! ARC attaches a GitHub runner to one warm builder for the lifetime of its RPC.
use crate::{
    job_cgroup::Group,
    online_rpc::{Config, wire::*},
};
use anyhow::{Context, Result, ensure};
use runner_event::Kind;
use runner_pool_server::{RunnerPool, RunnerPoolServer};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

const CONFIG: &str = "/run/distributed-nix-arc.json";
pub(crate) const NEXT_LIMIT: &str = "x-runner-next-limit";
pub(crate) const STANDBY: &str = "x-runner-standby";
pub const POISON: &str = "/run/distributed-nix-runner-poisoned";

#[derive(Clone, Deserialize, Serialize)]
pub struct Runtime {
    pub program: PathBuf,
    pub nix: PathBuf,
    pub fast_build: PathBuf,
    pub cgroup: PathBuf,
    pub work: PathBuf,
    pub database: PathBuf,
    pub ready: PathBuf,
    pub poison: PathBuf,
    pub node: String,
    pub slots: usize,
}

pub fn prepare() -> Result<()> {
    let image: serde_json::Value =
        serde_json::from_slice(&fs::read("/etc/distributed-nix/runtime.json")?)?;
    let Some(program) = image["githubRunner"].as_str() else {
        return Ok(());
    };
    let cgroup = crate::job_cgroup::parent(Path::new("/run/distributed-nix-cgroups"))?;
    for path in [
        "/work/arc",
        "/work/cache",
        "/run/distributed-nix-runner/jobs",
    ] {
        fs::create_dir_all(path)?;
    }
    std::os::unix::fs::chown("/work/cache", Some(1001), Some(1001))?;
    let runtime = Runtime {
        program: program.into(),
        nix: PathBuf::from(image["nix"].as_str().context("runtime Nix")?).join("bin/nix"),
        fast_build: image["nixFastBuild"]
            .as_str()
            .context("runtime nix-fast-build")?
            .into(),
        cgroup,
        work: "/work/arc".into(),
        database: "/var/lib/distributed-nix/runner-starts.sqlite".into(),
        ready: "/run/distributed-nix-ready".into(),
        poison: POISON.into(),
        node: std::env::var("DISTRIBUTED_NIX_NODE_NAME")?,
        slots: std::env::var("DISTRIBUTED_NIX_ARC_SLOTS")
            .unwrap_or_else(|_| "1".into())
            .parse()?,
    };
    fs::write(CONFIG, serde_json::to_vec(&runtime)?)?;
    Ok(())
}

#[derive(Clone)]
pub struct Service {
    token: Arc<Vec<u8>>,
    runtime: Option<Runtime>,
    starts: Option<Arc<Mutex<Connection>>>,
    slots: Arc<Semaphore>,
    listeners: Arc<Mutex<Vec<Weak<RunnerClaim>>>>,
    poisoned: Arc<AtomicBool>,
}
impl Service {
    pub fn new(token: &str, runtime: Option<Runtime>) -> Result<Self> {
        let slots = runtime.as_ref().map_or(1, |r| r.slots);
        ensure!(
            slots > 0 && slots <= Semaphore::MAX_PERMITS,
            "invalid ARC slot count"
        );
        let starts = runtime.as_ref().map(|r| -> Result<_> {
            let db = Connection::open(&r.database)?;
            db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE IF NOT EXISTS starts (id TEXT PRIMARY KEY) STRICT;")?;
            Ok(Arc::new(Mutex::new(db)))
        }).transpose()?;
        Ok(Self {
            token: Arc::new(format!("Bearer {token}").into_bytes()),
            runtime,
            starts,
            slots: Arc::new(Semaphore::new(slots)),
            listeners: Arc::default(),
            poisoned: Arc::new(AtomicBool::new(false)),
        })
    }
    fn reserve(
        &self,
        runtime: &Runtime,
        claim: &Arc<RunnerClaim>,
    ) -> Result<OwnedSemaphorePermit, Status> {
        let mut listeners = self
            .listeners
            .lock()
            .map_err(|_| Status::internal("runner bookkeeping poisoned"))?;
        let available = self.slots.available_permits();
        if available == 0 {
            return Err(Status::resource_exhausted("builder occupied"));
        }
        listeners.retain(|entry| entry.strong_count() > 0);
        if claim.max_attached != 0 {
            let mut standby = false;
            let waiting = listeners
                .iter()
                .filter_map(Weak::upgrade)
                .filter(|other| other.pool == claim.pool)
                .filter(|other| match phase(&runtime.cgroup, &other.id) {
                    Phase::Busy => false,
                    Phase::Starting => true,
                    Phase::Listening => {
                        standby = true;
                        true
                    }
                })
                .count();
            let attached = runtime.slots - available;
            let score = waiting
                .saturating_mul(runtime.slots)
                .saturating_add(attached) as u64;
            if score >= claim.max_attached {
                let mut status = Status::aborted("builder already has runners");
                status
                    .metadata_mut()
                    .insert(NEXT_LIMIT, score.saturating_add(1).into());
                if standby {
                    status.metadata_mut().insert(STANDBY, 1_u64.into());
                }
                return Err(status);
            }
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("builder occupied"))?;
        if !claim.pool.is_empty() {
            listeners.push(Arc::downgrade(claim));
        }
        Ok(permit)
    }

    fn started(&self, id: &str) -> Result<(), Status> {
        self.starts
            .as_ref()
            .ok_or_else(|| Status::unimplemented("ARC runtime not installed"))?
            .lock()
            .map_err(|_| Status::internal("runner bookkeeping poisoned"))?
            .execute("INSERT INTO starts (id) VALUES (?1)", [id])
            .map_err(|e| {
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
                    Status::already_exists("runner attempt already started")
                } else {
                    Status::internal("cannot persist runner attempt")
                }
            })?;
        Ok(())
    }
}
pub fn server(config: &Config) -> Result<RunnerPoolServer<Service>> {
    let runtime = if config.index != 0 && Path::new(CONFIG).try_exists()? {
        Some(serde_json::from_slice(&fs::read(CONFIG)?)?)
    } else {
        None
    };
    Ok(
        RunnerPoolServer::new(Service::new(&config.token()?, runtime)?)
            .max_decoding_message_size(128 * 1024)
            .max_encoding_message_size(128 * 1024),
    )
}
fn event(kind: Kind) -> RunnerEvent {
    RunnerEvent {
        kind: kind as i32,
        output: vec![],
        exit_code: 0,
    }
}
fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

enum Phase {
    Starting,
    Listening,
    Busy,
}

fn phase(cgroup: &Path, id: &str) -> Phase {
    let Ok(pids) = fs::read_to_string(cgroup.join(format!("arc-{id}/cgroup.procs"))) else {
        return Phase::Starting;
    };
    let mut phase = Phase::Starting;
    for pid in pids.lines().filter_map(|s| s.parse::<u32>().ok()) {
        if let Ok(name) = fs::read_to_string(format!("/proc/{pid}/comm")) {
            match name.trim_end() {
                "Runner.Worker" => return Phase::Busy,
                "Runner.Listener" => phase = Phase::Listening,
                _ => {}
            }
        }
    }
    phase
}

fn busy_jobs(runtime: &Runtime, active: &mut BTreeSet<String>) -> Result<()> {
    for entry in fs::read_dir(&runtime.cgroup)? {
        let name = entry?.file_name();
        let Some(id) = name.to_str().and_then(|s| s.strip_prefix("arc-")) else {
            continue;
        };
        if valid_id(id) && matches!(phase(&runtime.cgroup, id), Phase::Busy) {
            active.insert(id.to_owned());
        }
    }
    // The listener reports completion after the worker exits. Wait for attachment cleanup.
    active.retain(|id| {
        runtime.cgroup.join(format!("arc-{id}")).exists() || runtime.work.join(id).exists()
    });
    Ok(())
}

async fn wait_for_jobs(runtime: &Runtime, quiet: Duration) -> Result<()> {
    use tokio::time::{Instant, sleep};
    let mut active = BTreeSet::new();
    let mut idle = None;
    loop {
        busy_jobs(runtime, &mut active)?;
        if active.is_empty() {
            if idle.get_or_insert_with(Instant::now).elapsed() >= quiet {
                return Ok(());
            }
        } else {
            idle = None;
        }
        sleep(Duration::from_millis(250)).await;
    }
}

pub(crate) async fn drain(limit: Duration) -> Result<()> {
    if limit.is_zero() || !Path::new(CONFIG).try_exists()? {
        return Ok(());
    }
    let runtime = serde_json::from_slice(&fs::read(CONFIG)?)?;
    let wait = wait_for_jobs(&runtime, Duration::from_secs(2));
    match tokio::time::timeout(limit, wait).await {
        Ok(result) => result,
        Err(_) => {
            eprintln!("ARC drain deadline reached after {limit:?}");
            Ok(())
        }
    }
}

async fn roots(base: PathBuf, root: PathBuf, id: String) -> Result<crate::online::RootGroup> {
    tokio::task::spawn_blocking(move || crate::online::group(&base, &root, Some(&id))).await?
}

// An interrupted/panicked handler cannot make a dirty slot available again.
struct Slot {
    permit: Option<OwnedSemaphorePermit>,
    poisoned: Arc<AtomicBool>,
    poison: PathBuf,
}
impl Slot {
    fn release(mut self) {
        drop(self.permit.take());
    }
}
impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            permit.forget();
            self.poisoned.store(true, Ordering::Release);
            let _ = fs::write(&self.poison, b"runner cleanup incomplete\n");
        }
    }
}

type Sender = mpsc::Sender<Result<RunnerEvent, Status>>;
async fn forward(mut input: impl AsyncRead + Unpin, sender: Sender) {
    let mut buffer = vec![0; 16384];
    while let Ok(size) = input.read(&mut buffer).await {
        if size == 0 {
            break;
        }
        let mut message = event(Kind::Output);
        message.output = buffer[..size].to_vec();
        if sender.send(Ok(message)).await.is_err() {
            break;
        }
    }
}

async fn execute(
    runtime: &Runtime,
    group: &Group,
    id: &str,
    start: RunnerStart,
    work: &Path,
    socket: &Path,
    sender: Sender,
) -> Result<i32> {
    let mut native = Command::new(std::env::current_exe()?);
    native
        .args(["node", "runner-daemon", "--notify-ready"])
        .env("DISTRIBUTED_NIX_POD_UID", format!("arc-{id}"))
        .env("DISTRIBUTED_NIX_SOCKET_PATH", socket)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    group.attach(&mut native, false)?;
    let mut native = native.spawn()?;
    let mut acknowledgement = [0];
    native
        .stdout
        .take()
        .context("native readiness pipe")?
        .read_exact(&mut acknowledgement)
        .await?;
    ensure!(
        acknowledgement == *b"R",
        "invalid native readiness acknowledgement"
    );

    let mut runner = Command::new(&runtime.program);
    runner
        .args(["run", "--jitconfig", &start.jit_config])
        .env_clear()
        .env(
            "PATH",
            format!("/opt/distributed-nix/bin:{}", std::env::var("PATH")?),
        )
        .env("DISTRIBUTED_NIX_REAL_NIX", &runtime.nix)
        .env("DISTRIBUTED_NIX_REAL_FAST_BUILD", &runtime.fast_build)
        .env("HOME", work)
        .env("RUNNER_ROOT", work)
        .env("XDG_CACHE_HOME", "/work/cache")
        .env("IETS_CACHE_DIR", work.join("iets"))
        .env("USER", "runner")
        .env("LOGNAME", "runner")
        .env("LANG", "C.UTF-8")
        .env("SSL_CERT_FILE", "/etc/ssl/certs/ca-certificates.crt")
        .env("NIX_SSL_CERT_FILE", "/etc/ssl/certs/ca-certificates.crt")
        .env("ACTIONS_RUNNER_RETURN_VERSION_DEPRECATED_EXIT_CODE", "true")
        .env("GITHUB_ACTIONS_RUNNER_EXTRA_USER_AGENT", start.user_agent)
        .env("CIBOX_NODE", &runtime.node)
        .env("CIBOX_POD_UID", id)
        .env("NIX_DAEMON_SOCKET_PATH", socket)
        .env("NIX_REMOTE", "daemon")
        .env(
            "NIX_CONFIG",
            "experimental-features = nix-command flakes ca-derivations\nflake-registry =\n",
        )
        .current_dir(work)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    group.attach(&mut runner, true)?;
    let mut runner = runner.spawn()?;
    let mut output = JoinSet::new();
    output.spawn(forward(
        runner.stdout.take().context("runner stdout")?,
        sender.clone(),
    ));
    output.spawn(forward(
        runner.stderr.take().context("runner stderr")?,
        sender.clone(),
    ));
    sender
        .send(Ok(event(Kind::Started)))
        .await
        .map_err(|_| anyhow::anyhow!("ARC client disconnected"))?;
    let status = tokio::select! {
        result = runner.wait() => result?,
        result = native.wait() => anyhow::bail!("job's native Nix daemon exited: {}", result?),
    };
    Ok(status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)))
}

impl Service {
    fn ready<T>(&self, request: &Request<T>) -> Result<Runtime, Status> {
        let supplied = request
            .metadata()
            .get("authorization")
            .map(|v| v.as_bytes())
            .unwrap_or_default();
        if !bool::from(supplied.ct_eq(&self.token)) {
            return Err(Status::unauthenticated("invalid runner token"));
        }
        let runtime = self
            .runtime
            .clone()
            .ok_or_else(|| Status::unimplemented("ARC runtime not installed"))?;
        if self.poisoned.load(Ordering::Acquire) || !runtime.ready.is_file() {
            return Err(Status::unavailable("builder not ready"));
        }
        Ok(runtime)
    }
}

#[tonic::async_trait]
impl RunnerPool for Service {
    async fn capacity(&self, request: Request<Empty>) -> Result<Response<RunnerCapacity>, Status> {
        let runtime = self.ready(&request)?;
        let (idle, workers, concurrent_build) = tokio::task::spawn_blocking(crate::ci::estimate)
            .await
            .map_err(|_| Status::internal("capacity sampler stopped"))?
            .map_err(|_| Status::unavailable("capacity measurement unavailable"))?;
        let available = self.slots.available_permits();
        if available == 0 {
            return Err(Status::resource_exhausted("builder occupied"));
        }
        Ok(Response::new(RunnerCapacity {
            attached: (runtime.slots - available) as u64,
            idle,
            workers,
            concurrent_build,
        }))
    }

    type AttachStream = ReceiverStream<Result<RunnerEvent, Status>>;
    async fn attach(
        &self,
        request: Request<tonic::Streaming<RunnerInput>>,
    ) -> Result<Response<Self::AttachStream>, Status> {
        let runtime = self.ready(&request)?;
        let mut input = request.into_inner();
        let claim = match input.message().await?.and_then(|m| m.message) {
            Some(runner_input::Message::Claim(claim))
                if valid_id(&claim.id) && (claim.pool.is_empty() || valid_id(&claim.pool)) =>
            {
                Arc::new(claim)
            }
            _ => {
                return Err(Status::invalid_argument(
                    "first message must claim a valid runner ID",
                ));
            }
        };
        let permit = self.reserve(&runtime, &claim)?;
        let (sender, receiver) = mpsc::channel(16);
        let service = self.clone();
        tokio::spawn(async move {
            // No executable starts until the client chooses this reservation.
            if sender.send(Ok(event(Kind::Reserved))).await.is_err() {
                return;
            }
            let start = tokio::select! {
                _ = sender.closed() => return,
                next = input.message() => match next {
                    Ok(Some(RunnerInput { message: Some(runner_input::Message::Start(start)) })) => start,
                    _ => return,
                }
            };
            if start.jit_config.is_empty()
                || start.jit_config.len() > 65536
                || !start
                    .jit_config
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b))
                || start.user_agent.len() > 512
                || !start
                    .user_agent
                    .bytes()
                    .all(|b| b.is_ascii_graphic() || b == b' ')
            {
                let _ = sender
                    .send(Err(Status::invalid_argument(
                        "invalid runner configuration",
                    )))
                    .await;
                return;
            }
            if service.poisoned.load(Ordering::Acquire) || !runtime.ready.is_file() {
                let _ = sender
                    .send(Err(Status::unavailable("builder not ready")))
                    .await;
                return;
            }
            if let Err(error) = service.started(&claim.id) {
                let _ = sender.send(Err(error)).await;
                return;
            }
            let slot = Slot {
                permit: Some(permit),
                poisoned: service.poisoned.clone(),
                poison: runtime.poison.clone(),
            };
            let work = runtime.work.join(&claim.id);
            let socket = PathBuf::from(format!(
                "/run/distributed-nix-runner/jobs/{}.sock",
                claim.id
            ));
            let group = match Group::new(&runtime.cgroup, &claim.id) {
                Ok(group) => group,
                Err(error) => {
                    let _ = sender
                        .send(Err(Status::failed_precondition(error.to_string())))
                        .await;
                    return;
                }
            };
            let roots = match roots(
                crate::node::BASE.into(),
                crate::node::ROOT.into(),
                format!("arc-{}", claim.id),
            )
            .await
            {
                Ok(roots) => roots,
                Err(error) => {
                    let _ = sender.send(Err(Status::internal(error.to_string()))).await;
                    return;
                }
            };
            let result = async {
                fs::create_dir(&work)?;
                fs::set_permissions(&work, fs::Permissions::from_mode(0o700))?;
                std::os::unix::fs::chown(&work, Some(1001), Some(1001))?;
                tokio::select! {
                    result = execute(&runtime, &group, &claim.id, start, &work, &socket, sender.clone()) => result,
                    _ = sender.closed() => anyhow::bail!("ARC client disconnected"),
                    _ = input.message() => anyhow::bail!("ARC attachment ended"),
                }
            }.await;
            let cleanup = async {
                group.stop().await?;
                if socket.try_exists()? {
                    fs::remove_file(&socket)?;
                }
                tokio::task::spawn_blocking(move || {
                    if work.exists() {
                        fs::remove_dir_all(work)
                    } else {
                        Ok(())
                    }
                })
                .await??;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = cleanup {
                // Keep pins until this poisoned builder exits if descendants remain.
                std::mem::forget(roots);
                eprintln!("ARC cleanup failed: {error:#}");
                let _ = sender
                    .send(Err(Status::internal(
                        "builder cleanup failed; restarting required",
                    )))
                    .await;
                return;
            }
            drop(roots);
            drop(claim);
            slot.release();
            let reply = match result {
                Ok(code) => {
                    let mut message = event(Kind::Exited);
                    message.exit_code = code;
                    Ok(message)
                }
                Err(error) => Err(Status::failed_precondition(error.to_string())),
            };
            let _ = sender.send(reply).await;
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_pool_client::RunnerPoolClient;
    use tonic::transport::server::TcpIncoming;

    #[tokio::test(flavor = "current_thread")]
    async fn contended_root_lock_keeps_rpc_runtime_available() -> Result<()> {
        use crate::util::Lock;
        use std::{future::Future, task::Poll};
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir()?;
        let base = dir.path().join("metadata");
        let root = dir.path().join("store");
        let gate = Lock::acquire(&base.join("online-roots.lock"), false)?;
        let mut acquisition = std::pin::pin!(roots(base, root, "arc-test".into()));
        std::future::poll_fn(|cx| {
            assert!(acquisition.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let transfer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            socket.write_all(b"R").await
        });
        let mut socket = tokio::net::TcpStream::connect(address).await?;
        let mut byte = [0];
        socket.read_exact(&mut byte).await?;
        assert_eq!(byte, *b"R");
        transfer.await??;
        drop(gate);
        drop(acquisition.await?);
        Ok(())
    }

    fn runtime(base: &Path) -> Runtime {
        Runtime {
            program: base.join("never-execute"),
            nix: base.join("nix"),
            fast_build: base.join("nix-fast-build"),
            cgroup: base.join("no-cgroups"),
            work: base.join("work"),
            database: base.join("starts.sqlite"),
            ready: base.join("ready"),
            poison: base.join("poison"),
            node: "test-node".into(),
            slots: 1,
        }
    }

    type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

    async fn listen(service: Service) -> Result<(String, Server)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(RunnerPoolServer::new(service))
                .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
                .await
        });
        Ok((address, server))
    }

    async fn builders(path: &Path) -> Result<(Vec<String>, Vec<Service>, Vec<Server>)> {
        let mut nodes = Vec::new();
        let mut servers = Vec::new();
        let mut services = Vec::new();
        for i in 0..3 {
            let base = path.join(i.to_string());
            fs::create_dir(&base)?;
            let mut runtime = runtime(&base);
            runtime.slots = 4;
            fs::write(&runtime.ready, b"")?;
            let service = Service::new("test-token", Some(runtime))?;
            let (node, server) = listen(service.clone()).await?;
            nodes.push(node);
            servers.push(server);
            services.push(service);
        }
        Ok((nodes, services, servers))
    }

    #[tokio::test]
    async fn capacity_is_advisory_and_never_occupies_a_slot() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (nodes, services, servers) = builders(dir.path()).await?;
        let token = tonic::metadata::MetadataValue::from_static("Bearer test-token");
        let mut client = RunnerPoolClient::connect(format!("http://{}", nodes[0])).await?;
        assert_eq!(
            client.capacity(Empty {}).await.unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        let sample = || {
            let mut request = Request::new(Empty {});
            request
                .metadata_mut()
                .insert("authorization", token.clone());
            request
        };
        assert_eq!(client.capacity(sample()).await?.into_inner().attached, 0);
        assert!(services.iter().all(|s| s.slots.available_permits() == 4));
        let claim = async |id: &str| {
            let samples: Vec<_> = [(9, 6, false), (5, 5, true), (2, 2, true)]
                .into_iter()
                .enumerate()
                .map(|(i, (idle, workers, concurrent_build))| {
                    (
                        nodes[i].as_str(),
                        RunnerCapacity {
                            attached: 0,
                            idle,
                            workers,
                            concurrent_build,
                        },
                    )
                })
                .collect();
            crate::arc_client::reserve_preferred(
                async move || samples.clone(),
                crate::arc_client::Placement::Ci,
                id,
                "build",
                &token,
                Duration::from_secs(2),
            )
            .await
        };
        let a = claim("a").await.unwrap();
        let b = claim("b").await.unwrap();
        let c = claim("c").await.unwrap();
        assert_eq!([a.0, b.0, c.0], [&nodes[1], &nodes[0], &nodes[2]]);
        assert_eq!(client.capacity(sample()).await?.into_inner().attached, 1);
        assert!(claim("d").await.is_none());
        let d = crate::arc_client::choose(&nodes, "d", "build", &token, &mut Vec::new()).await?;
        assert!(d.is_some());
        fs::remove_file(dir.path().join("0/ready"))?;
        assert_eq!(
            client.capacity(sample()).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );
        for server in servers {
            server.abort();
        }
        Ok(())
    }

    fn runner_process(
        name: &str,
    ) -> Result<(
        tokio::sync::oneshot::Receiver<libc::pid_t>,
        std::sync::mpsc::Sender<()>,
        std::thread::JoinHandle<()>,
    )> {
        let (ready, pid) = tokio::sync::oneshot::channel();
        let (done, stop) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                ready.send(unsafe { libc::gettid() }).unwrap();
                let _ = stop.recv();
            })?;
        Ok((pid, done, thread))
    }

    #[tokio::test]
    async fn shared_pool_spreads_related_listeners_in_any_order() -> Result<()> {
        use crate::arc_client::{
            Placement::{AvoidCi, Ci},
            reserve_preferred,
        };
        for order in [
            [Ci, AvoidCi, AvoidCi],
            [AvoidCi, Ci, AvoidCi],
            [AvoidCi, AvoidCi, Ci],
        ] {
            let dir = tempfile::tempdir()?;
            let (nodes, services, servers) = builders(dir.path()).await?;
            let token = "Bearer test-token".parse()?;
            let claim = async |id: &str, mode| {
                let hints = [(9, 6, false), (4, 4, true), (11, 6, true)];
                let sample = async || {
                    hints
                        .iter()
                        .enumerate()
                        .map(|(i, &(idle, workers, concurrent_build))| {
                            (
                                nodes[i].as_str(),
                                RunnerCapacity {
                                    idle,
                                    workers,
                                    concurrent_build,
                                    attached: (4 - services[i].slots.available_permits()) as u64,
                                },
                            )
                        })
                        .collect()
                };
                reserve_preferred(sample, mode, id, "shared", &token, Duration::from_secs(2)).await
            };
            let mut held = Vec::new();
            for (i, mode) in order.into_iter().enumerate() {
                let (node, slot) = claim(&format!("job-{i}"), mode).await.unwrap();
                assert_eq!(node == nodes[2], mode == Ci);
                held.push(slot);
            }
            assert!(services.iter().all(|s| s.slots.available_permits() == 3));
            assert!(claim("overflow", AvoidCi).await.is_none());
            let extra =
                crate::arc_client::choose(&nodes, "overflow", "shared", &token, &mut Vec::new())
                    .await?;
            assert!(extra.is_some());
            for other in [0, 1] {
                fs::remove_file(dir.path().join(format!("{other}/ready")))?;
            }
            for (input, mut events) in held {
                drop(input);
                assert!(events.message().await?.is_none());
            }
            let (last, _slot) = claim("only-ready", AvoidCi).await.unwrap();
            assert_eq!(last, nodes[2]);
            for server in servers {
                server.abort();
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn preferred_placement_rechecks_a_standby_before_accepting_less_capacity() -> Result<()> {
        use crate::arc_client::{Placement, choose, reserve_preferred};
        let dir = tempfile::tempdir()?;
        let (nodes, services, servers) = builders(dir.path()).await?;
        let token = "Bearer test-token".parse()?;
        let (first, _held) = choose(&nodes, "first", "ci", &token, &mut Vec::new())
            .await?
            .unwrap();
        assert_eq!(first, nodes[0]);
        let (listener, listening, listener_thread) = runner_process("Runner.Listener")?;
        let (worker, working, worker_thread) = runner_process("Runner.Worker")?;
        let (listener, worker) = (listener.await?, worker.await?);
        let group = dir.path().join("0/no-cgroups/arc-first");
        fs::create_dir_all(&group)?;
        let procs = group.join("cgroup.procs");
        let trial = async |placement, other: u32, start_worker: bool, fresh: u32| -> Result<_> {
            fs::write(&procs, format!("{listener}\n"))?;
            let mut passes = 0;
            let sample = async || {
                passes += 1;
                assert!(passes <= 2);
                if passes == 2 && start_worker {
                    fs::write(&procs, format!("{listener}\n{worker}\n")).unwrap();
                }
                let hint = |workers, attached| RunnerCapacity {
                    idle: workers + 2,
                    workers,
                    concurrent_build: true,
                    attached,
                };
                vec![
                    (
                        nodes[0].as_str(),
                        hint(if passes == 1 { 6 } else { fresh }, 1),
                    ),
                    (nodes[1].as_str(), hint(other, 1)),
                ]
            };
            let (node, (input, mut events)) = reserve_preferred(
                sample,
                placement,
                "next",
                "ci",
                &token,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            drop(input);
            assert!(events.message().await?.is_none());
            Ok((node, passes))
        };
        for (mode, other, start_worker, fresh, chosen, passes) in [
            (Placement::Ci, 6, false, 6, 1, 1),
            (Placement::Ci, 4, false, 6, 1, 2),
            (Placement::Ci, 4, true, 6, 0, 2),
            (Placement::Ci, 4, true, 2, 1, 2),
            (Placement::AvoidCi, 7, false, 6, 1, 2),
            (Placement::AvoidCi, 7, true, 6, 0, 2),
        ] {
            assert_eq!(
                trial(mode, other, start_worker, fresh).await?,
                (nodes[chosen].as_str(), passes)
            );
        }
        assert_eq!(services[0].slots.available_permits(), 3);
        assert_eq!(services[1].slots.available_permits(), 4);
        drop((listening, working));
        listener_thread.join().unwrap();
        worker_thread.join().unwrap();
        for server in servers {
            server.abort();
        }
        Ok(())
    }

    #[tokio::test]
    async fn drain_waits_for_active_attachment_cleanup_only() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let runtime = runtime(dir.path());
        let (pid, done, worker) = runner_process("Runner.Worker")?;
        let (listener, listening, thread) = runner_process("Runner.Listener")?;
        let group = runtime.cgroup.join("arc-run");
        let idle = runtime.cgroup.join("arc-standby");
        let listener = listener.await?;
        fs::create_dir_all(&group)?;
        fs::create_dir(&idle)?;
        fs::create_dir_all(runtime.work.join("run"))?;
        fs::write(idle.join("cgroup.procs"), format!("{listener}\n"))?;
        fs::write(
            group.join("cgroup.procs"),
            format!("{listener}\n{}\n", pid.await?),
        )?;
        let mut active = BTreeSet::new();
        busy_jobs(&runtime, &mut active)?;
        assert_eq!(active, BTreeSet::from(["run".into()]));
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                wait_for_jobs(&runtime, Duration::ZERO)
            )
            .await
            .is_err()
        );
        drop(done);
        worker.join().unwrap();
        busy_jobs(&runtime, &mut active)?;
        assert_eq!(active.len(), 1);
        fs::remove_dir_all(group)?;
        busy_jobs(&runtime, &mut active)?;
        assert_eq!(active.len(), 1);
        fs::remove_dir(runtime.work.join("run"))?;
        busy_jobs(&runtime, &mut active)?;
        assert!(active.is_empty());
        tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_jobs(&runtime, Duration::ZERO),
        )
        .await??;
        drop(listening);
        thread.join().unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn replace_busy_listeners_in_their_own_pool() -> Result<()> {
        use crate::arc_client::choose;
        let dir = tempfile::tempdir()?;
        let (nodes, _, servers) = builders(dir.path()).await?;
        let token = "Bearer test-token".parse()?;
        let reserve = async |id: &str, pool: &str| {
            choose(&nodes, id, pool, &token, &mut Vec::new())
                .await?
                .context("no slot")
        };
        let other = reserve("other", "second").await?;
        let a = reserve("a", "first").await?;
        let b = reserve("b", "first").await?;
        let c = reserve("c", "first").await?;
        assert_eq!(
            [other.0, a.0, b.0, c.0],
            [&nodes[0], &nodes[1], &nodes[2], &nodes[0]]
        );
        let (listener, listening, listener_thread) = runner_process("Runner.Listener")?;
        let listener = listener.await?;
        for (i, id) in [(0, "c"), (1, "a"), (2, "b")] {
            let group = dir.path().join(format!("{i}/no-cgroups/arc-{id}"));
            fs::create_dir_all(&group)?;
            fs::write(group.join("cgroup.procs"), format!("{listener}\n"))?;
        }
        let mut pending = std::pin::pin!(reserve("new", "first"));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut pending)
                .await
                .is_err()
        );
        let (pid, done, worker) = runner_process("Runner.Worker")?;
        fs::write(
            dir.path().join("0/no-cgroups/arc-c/cgroup.procs"),
            format!("{listener}\n{}\n", pid.await?),
        )?;
        let replacement =
            tokio::time::timeout(std::time::Duration::from_secs(3), pending).await??;
        assert_eq!(replacement.0, nodes[0]);
        drop((done, listening));
        worker.join().unwrap();
        listener_thread.join().unwrap();
        for server in servers {
            server.abort();
        }
        Ok(())
    }

    #[tokio::test]
    async fn spread_over_builders_and_fill_every_slot() -> Result<()> {
        use crate::arc_client::choose;
        let dir = tempfile::tempdir()?;
        let (nodes, services, servers) = builders(dir.path()).await?;
        let token = "Bearer test-token".parse()?;
        let mut slots = Vec::new();
        let claim = async |n: usize| {
            choose(
                &nodes,
                &format!("client-{n}"),
                "team",
                &token,
                &mut Vec::new(),
            )
            .await
        };
        for i in 0..4 {
            let (a, b, c) = tokio::try_join!(claim(3 * i), claim(3 * i + 1), claim(3 * i + 2))?;
            let mut selected = Vec::new();
            for entry in [a, b, c] {
                let (node, slot) = entry.unwrap();
                selected.push(node);
                slots.push((node, slot));
            }
            selected.sort();
            selected.dedup();
            assert_eq!(selected.len(), 3, "round {i}");
        }
        let mut waiting = Vec::new();
        assert!(
            choose(&nodes, "queued", "team", &token, &mut waiting)
                .await?
                .is_none()
        );
        assert_eq!(waiting.len(), 3);
        let (released, (input, mut events)) = slots.remove(1);
        drop(input);
        assert!(events.message().await?.is_none());
        let (node, _slot) = choose(&nodes, "queued", "team", &token, &mut Vec::new())
            .await?
            .unwrap();
        assert_eq!(node, released);
        for service in &services {
            assert_eq!(service.slots.available_permits(), 0);
            assert!(!service.runtime.as_ref().unwrap().work.exists());
        }
        for server in servers {
            server.abort();
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_stalled_builder_does_not_block_a_second_attachment() -> Result<()> {
        use crate::arc_client::choose;
        let dir = tempfile::tempdir()?;
        let mut runtime = runtime(dir.path());
        runtime.slots = 2;
        fs::write(&runtime.ready, b"")?;
        let (healthy, server) = listen(Service::new("test-token", Some(runtime))?).await?;
        let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let nodes = [healthy, stalled.local_addr()?.to_string()];
        let token = "Bearer test-token".parse()?;
        let first = choose(&nodes, "first", "", &token, &mut Vec::new())
            .await?
            .unwrap();
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            choose(&nodes, "second", "", &token, &mut Vec::new()),
        )
        .await??
        .unwrap();
        assert_eq!(first.0, nodes[0]);
        assert_eq!(second.0, nodes[0]);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn attachment_reserves_without_executing_and_disconnect_releases() -> Result<()> {
        for capacity in [1, 4] {
            let dir = tempfile::tempdir()?;
            let mut runtime = runtime(dir.path());
            runtime.slots = capacity;
            fs::write(&runtime.ready, b"")?;
            let service = Service::new("test-token", Some(runtime.clone()))?;
            let (address, server) = listen(service.clone()).await?;
            let mut client = RunnerPoolClient::connect(format!("http://{address}")).await?;
            let request = |token: &str, id: &str| {
                let (sender, receiver) = mpsc::channel(2);
                sender
                    .try_send(RunnerInput {
                        message: Some(runner_input::Message::Claim(RunnerClaim {
                            id: id.into(),
                            max_attached: 0,
                            pool: String::new(),
                        })),
                    })
                    .unwrap();
                let mut request = Request::new(ReceiverStream::new(receiver));
                request
                    .metadata_mut()
                    .insert("authorization", format!("Bearer {token}").parse().unwrap());
                (sender, request)
            };
            let (_unauthorized, req) = request("wrong", "first");
            assert_eq!(
                client.attach(req).await.unwrap_err().code(),
                tonic::Code::Unauthenticated
            );
            let (_invalid, req) = request("test-token", "../escape");
            assert_eq!(
                client.attach(req).await.unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
            let (input, req) = request("test-token", "first");
            let mut events = client.attach(req).await?.into_inner();
            assert_eq!(events.message().await?.unwrap().kind, Kind::Reserved as i32);
            let mut other_reservations = Vec::new();
            for i in 1..capacity {
                let (input, req) = request("test-token", &format!("parallel-{i}"));
                let mut stream = client.attach(req).await?.into_inner();
                assert_eq!(stream.message().await?.unwrap().kind, Kind::Reserved as i32);
                other_reservations.push((input, stream));
            }
            assert!(!runtime.work.exists());
            assert_eq!(
                service.starts.as_ref().unwrap().lock().unwrap().query_row(
                    "SELECT count(*) FROM starts",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            let (_busy, req) = request("test-token", "second");
            assert_eq!(
                client.attach(req).await.unwrap_err().code(),
                tonic::Code::ResourceExhausted
            );
            drop(input);
            assert!(events.message().await?.is_none());
            drop(service.slots.acquire().await?);
            let (input, req) = request("test-token", "second");
            let mut events = client.attach(req).await?.into_inner();
            assert_eq!(events.message().await?.unwrap().kind, Kind::Reserved as i32);
            input
                .send(RunnerInput {
                    message: Some(runner_input::Message::Start(RunnerStart {
                        jit_config: "not base64!".into(),
                        user_agent: String::new(),
                    })),
                })
                .await?;
            assert_eq!(
                events.message().await.unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
            drop(service.slots.acquire().await?);
            let (late, req) = request("test-token", "late");
            let mut events = client.attach(req).await?.into_inner();
            assert_eq!(events.message().await?.unwrap().kind, Kind::Reserved as i32);
            fs::remove_file(&runtime.ready)?;
            late.send(RunnerInput {
                message: Some(runner_input::Message::Start(RunnerStart {
                    jit_config: "YWJj".into(),
                    user_agent: String::new(),
                })),
            })
            .await?;
            assert_eq!(
                events.message().await.unwrap_err().code(),
                tonic::Code::Unavailable
            );
            let (_input, req) = request("test-token", "closed");
            assert_eq!(
                client.attach(req).await.unwrap_err().code(),
                tonic::Code::Unavailable
            );
            drop(service.slots.acquire().await?);
            assert!(!runtime.poison.exists());
            assert!(!runtime.work.exists());
            for (input, mut stream) in other_reservations {
                drop(input);
                assert!(stream.message().await?.is_none());
            }
            drop(service.slots.acquire_many(capacity as u32).await?);
            server.abort();
        }
        Ok(())
    }

    #[test]
    fn attempt_ids_survive_restart_and_cleanup_failure_poison_is_fail_closed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let runtime = runtime(dir.path());
        let mut invalid = runtime.clone();
        invalid.slots = 0;
        assert!(Service::new("token", Some(invalid)).is_err());
        let service = Service::new("token", Some(runtime.clone()))?;
        service.started("first")?;
        drop(service);
        let service = Service::new("token", Some(runtime.clone()))?;
        assert_eq!(
            service.started("first").unwrap_err().code(),
            tonic::Code::AlreadyExists
        );
        service.started("second")?;
        let slot = Slot {
            permit: Some(service.slots.clone().try_acquire_owned()?),
            poisoned: service.poisoned.clone(),
            poison: runtime.poison.clone(),
        };
        slot.release();
        assert_eq!(service.slots.available_permits(), 1);
        let slot = Slot {
            permit: Some(service.slots.clone().try_acquire_owned()?),
            poisoned: service.poisoned.clone(),
            poison: runtime.poison.clone(),
        };
        drop(slot);
        assert!(service.poisoned.load(Ordering::Acquire));
        assert!(runtime.poison.is_file());
        assert_eq!(service.slots.available_permits(), 0);
        Ok(())
    }
}
