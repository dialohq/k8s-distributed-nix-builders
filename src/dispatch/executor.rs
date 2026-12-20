use super::{broker::event, *};
use crate::{job_cgroup::Group, online::RootGroup, util::Lock};
use build_event::Kind;
use std::{
    collections::BTreeMap,
    process::{ExitStatus, Stdio},
    sync::{Mutex, Weak},
};
use tokio::{
    process::Command,
    sync::{broadcast, mpsc, watch},
    time::timeout,
};

#[derive(Default, Clone)]
pub(super) struct Jobs(Arc<Mutex<BTreeMap<String, Weak<Subscription>>>>);

#[derive(Clone, Debug)]
enum Phase {
    Preparing,
    Busy,
    Ready,
    Done(BuildEvent),
}

struct Subscription {
    outputs: Vec<String>,
    progress: watch::Receiver<Phase>,
    inputs: mpsc::Sender<(u32, Vec<String>)>,
    log: broadcast::Sender<Vec<u8>>,
}

struct Work {
    progress: watch::Sender<Phase>,
    inputs: mpsc::Receiver<(u32, Vec<String>)>,
    log: broadcast::Sender<Vec<u8>>,
}

impl Jobs {
    fn join(&self, job: &BuildRequest) -> Result<(Arc<Subscription>, Option<Work>), Status> {
        let mut jobs = self.0.lock().map_err(|_| Status::internal("work lock"))?;
        if let Some(active) = jobs.get(&job.drv).and_then(Weak::upgrade) {
            if active.outputs != job.outputs {
                return Err(Status::invalid_argument("conflicting derivation outputs"));
            }
            return Ok((active, None));
        }
        jobs.retain(|_, s| s.strong_count() > 0);
        let (publish, progress) = watch::channel(Phase::Preparing);
        let (inputs, requests) = mpsc::channel(1);
        let (log, _) = broadcast::channel(64);
        let ticket = Arc::new(Subscription {
            outputs: job.outputs.clone(),
            progress,
            inputs,
            log: log.clone(),
        });
        jobs.insert(job.drv.clone(), Arc::downgrade(&ticket));
        Ok((
            ticket,
            Some(Work {
                progress: publish,
                inputs: requests,
                log,
            }),
        ))
    }
}

struct Lease {
    _maintenance: Lock,
    _active: Lock,
    _roots: RootGroup,
    id: String,
    hit: bool,
}

fn reserve(node: &Node, job: &BuildRequest) -> Result<Lease> {
    let active = Lock::acquire(&node.base.join("active-builds.lock"), true)?;
    let gate = Lock::acquire(&node.base.join("maintenance.lock"), true)?;
    ensure!(
        Path::new(crate::pod::READY).exists() && node.base.join("ready").exists(),
        "builder draining"
    );
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
    let id = format!("build-{:032x}", u128::from_be_bytes(bytes));
    let roots = crate::online::group(&node.base, &node.root, Some(&id))?;
    roots.pin(node, &job.outputs)?;
    let hit = placement::registered(node, &job.outputs)?;
    Ok(Lease {
        _maintenance: gate,
        _active: active,
        _roots: roots,
        id,
        hit,
    })
}

impl Pool {
    pub(super) async fn accept(
        &self,
        mut incoming: tonic::Streaming<BuildInput>,
    ) -> Result<Response<Stream<BuildEvent>>, Status> {
        let first = timeout(SETUP, incoming.message())
            .await
            .map_err(unavailable)??
            .ok_or_else(|| Status::invalid_argument("missing request"))?;
        let job = first
            .request
            .ok_or_else(|| Status::invalid_argument("missing derivation"))?;
        self.validate(&job)?;
        if job.origin as usize == self.index || !first.inputs.is_empty() {
            return Err(Status::invalid_argument("invalid build origin"));
        }
        let (ticket, work) = self.jobs.join(&job)?;
        let origin = job.origin;
        if let Some(mut work) = work {
            let pool = self.clone();
            tokio::spawn(async move {
                if let Err(error) = work.run(&pool, &job).await {
                    eprintln!("builder {} failed: {error:#}", job.drv);
                    work.progress.send_replace(Phase::Done(event(
                        Kind::Interrupted,
                        format!("{error:#}\n"),
                    )));
                }
            });
        }
        let mut state = ticket.progress.clone();
        let phase = state
            .wait_for(|s| !matches!(s, Phase::Preparing))
            .await
            .map_err(unavailable)?
            .clone();
        match phase {
            Phase::Busy => return Err(Status::resource_exhausted("builder occupied")),
            Phase::Done(result) if result.kind == Kind::Interrupted as i32 => {
                return Err(Status::unavailable("remote reservation declined"));
            }
            _ => {}
        }
        let (sender, receiver) = mpsc::channel(16);
        sender
            .try_send(Ok(event(Kind::Reserved, [])))
            .map_err(unavailable)?;
        tokio::spawn(async move {
            let result = tokio::select! {
                _ = sender.closed() => return,
                result = subscribe(origin, &ticket, incoming, &sender) => result,
            };
            if let Err(error) = result {
                let _ = sender.send(Err(unavailable(error))).await;
            } else {
                sender.closed().await;
            }
            drop(ticket);
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

async fn subscribe(
    origin: u32,
    ticket: &Subscription,
    mut incoming: tonic::Streaming<BuildInput>,
    sender: &mpsc::Sender<Result<BuildEvent, Status>>,
) -> Result<()> {
    let args = timeout(Duration::from_secs(30), incoming.message())
        .await??
        .context("missing inputs")?;
    ensure!(
        args.request.is_none() && args.inputs.iter().all(|p| crate::manifest::valid_path(p)),
        "invalid build inputs"
    );
    let mut progress = ticket.progress.clone();
    let mut output = ticket.log.subscribe();
    let _ = ticket.inputs.try_send((origin, args.inputs));
    loop {
        let current = progress.borrow_and_update().clone();
        if let Phase::Done(final_event) = current {
            while let Ok(bytes) = output.try_recv() {
                sender.send(Ok(event(Kind::Output, bytes))).await?;
            }
            sender.send(Ok(final_event)).await?;
            return Ok(());
        }
        tokio::select! {
            result = progress.changed() => result?,
            message = output.recv() => match message {
                Ok(data) => sender.send(Ok(event(Kind::Output, data))).await?,
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    sender.send(Ok(event(Kind::Output, b"[log output truncated]\n"))).await?;
                }
                Err(e) => return Err(e.into()),
            },
        }
    }
}

impl Work {
    async fn try_slot(job: &BuildRequest) -> Result<Option<(u32, tokio::process::Child)>> {
        let (offer, child) = placement::capacity(Some(job.cores)).await?;
        Ok((offer.idle > 0).then_some((offer.idle, child)))
    }

    async fn wait_slot(job: &BuildRequest) -> Result<(u32, tokio::process::Child)> {
        let started = tokio::time::Instant::now();
        loop {
            if let Some(slot) = Self::try_slot(job).await? {
                return Ok(slot);
            }
            ensure!(Path::new(crate::pod::READY).exists(), "builder draining");
            ensure!(
                started.elapsed() < Duration::from_secs(600),
                "capacity wait expired"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    async fn run(&mut self, pool: &Pool, job: &BuildRequest) -> Result<()> {
        let (node, request) = (pool.node.clone(), job.clone());
        let lease = tokio::task::spawn_blocking(move || reserve(&node, &request)).await??;
        let pending = broker::output_lock(&pool.node, job)?;
        let mut slot = if !lease.hit && pending.is_none() {
            let Some(grant) = Self::try_slot(job).await? else {
                self.progress.send_replace(Phase::Busy);
                return Ok(());
            };
            Some(grant)
        } else {
            None
        };
        self.progress.send_replace(Phase::Ready);
        let Some((origin, inputs)) = (tokio::select! {
            _ = self.progress.closed() => return Ok(()),
            next = self.inputs.recv() => next,
        }) else {
            return Ok(());
        };
        if let Some(lock) = pending.filter(|_| !lease.hit) {
            tokio::select! {
                _ = self.progress.closed() => return Ok(()),
                result = broker::wait_for_local_build(&lock) => result?,
            }
            drop(lock);
            let (node, paths) = (pool.node.clone(), job.outputs.clone());
            if !tokio::task::spawn_blocking(move || placement::registered(&node, &paths)).await?? {
                // A competing Nix request can release its lock on #postpone without building.
                slot = Some(tokio::select! {
                    _ = self.progress.closed() => return Ok(()),
                    grant = Self::wait_slot(job) => grant?,
                });
            }
        }
        let result = if let Some((cores, _hold)) = slot {
            let proxy = pool.proxy(origin as usize)?;
            let req = serde_json::to_vec(&serde_json::json!({
                "drv":job.drv,"outputs":job.outputs,"inputs":inputs,"source":proxy.uri,"cores":cores
            }))?;
            let parent = crate::job_cgroup::jobs()?;
            let group = Group::new(&parent, &lease.id)?;
            eprintln!(
                "realising {} from builder {} with {} cores",
                job.drv,
                origin - 1,
                cores
            );
            let result = tokio::select! {
                _ = self.progress.closed() => Ok(None),
                status = self.realise(&group, &pool.node, &lease.id, &req) => status.map(Some),
            };
            let oom = group.oom_killed();
            group.stop().await?;
            if oom {
                eprintln!("remote derivation {} killed by the OOM killer", job.drv);
                event(
                    Kind::Failed,
                    b"remote derivation killed by the OOM killer\n",
                )
            } else {
                let Some(status) = result? else { return Ok(()) };
                worker_result(&job.drv, status)
            }
        } else {
            event(Kind::Built, [])
        };
        self.progress.send_replace(Phase::Done(result));
        self.progress.closed().await;
        drop(lease);
        Ok(())
    }

    async fn realise(
        &self,
        group: &Group,
        node: &Node,
        id: &str,
        request: &[u8],
    ) -> Result<ExitStatus> {
        let mut command = Command::new(std::env::current_exe()?);
        command
            .arg("native-realise")
            .arg(&node.root)
            .env("DISTRIBUTED_NIX_POD_UID", id)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .stdout(Stdio::null())
            .kill_on_drop(true);
        group.attach(&mut command, false)?;
        let mut child = command.spawn()?;
        let mut log = child.stderr.take().context("missing worker log")?;
        child
            .stdin
            .take()
            .context("missing worker pipe")?
            .write_all(request)
            .await?;
        let mut chunk = vec![0; 16384];
        loop {
            let n = log.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            let _ = self.log.send(chunk[..n].to_vec());
        }
        Ok(child.wait().await?)
    }
}

fn worker_result(drv: &str, status: ExitStatus) -> BuildEvent {
    if status.success() {
        event(Kind::Built, [])
    } else if status.code() == Some(100) {
        event(Kind::Failed, b"remote derivation failed\n")
    } else {
        eprintln!("remote derivation {drv} interrupted ({status})");
        event(
            Kind::Interrupted,
            format!("build process interrupted ({status})\n"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_a_crash_from_a_derivation_failure() {
        use std::os::unix::process::ExitStatusExt;
        let result = |raw| worker_result("test.drv", ExitStatus::from_raw(raw));
        assert_eq!(result(0).kind, Kind::Built as i32);
        assert_eq!(result(100 << 8).kind, Kind::Failed as i32);
        let crashed = result(libc::SIGBUS);
        assert_eq!(crashed.kind, Kind::Interrupted as i32);
        assert!(String::from_utf8_lossy(&crashed.data).contains("signal"));
    }

    #[tokio::test]
    async fn simultaneous_requests_share_one_worker_until_last_subscriber_leaves() -> Result<()> {
        let jobs = Jobs::default();
        let mut req = BuildRequest {
            drv: "drv".into(),
            outputs: vec!["out".into()],
            origin: 1,
            ..Default::default()
        };
        let (a, work) = jobs.join(&req)?;
        let work = work.unwrap();
        req.origin = 2;
        let (b, second) = jobs.join(&req)?;
        assert!(second.is_none() && Arc::ptr_eq(&a, &b));
        req.outputs.push("other".into());
        assert!(jobs.join(&req).is_err());
        req.outputs.pop();
        drop(a);
        assert!(!work.progress.is_closed());
        let failed = event(Kind::Failed, b"build error");
        work.progress.send(Phase::Done(failed.clone()))?;
        assert!(matches!(b.progress.borrow().clone(), Phase::Done(e) if e == failed));
        drop(b);
        timeout(SETUP, work.progress.closed()).await?;
        assert!(jobs.join(&req)?.1.is_some());
        Ok(())
    }
}
