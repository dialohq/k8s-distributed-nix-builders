use super::*;
use anyhow::bail;
use futures_util::future::join_all;
use rusqlite::{Connection, OpenFlags};
use std::{
    collections::{BTreeMap, BTreeSet},
    process::Stdio,
    sync::{Mutex, Weak},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    sync::mpsc,
    time::timeout,
};

#[derive(Default, Clone)]
pub(super) struct Routes(Arc<Mutex<BTreeMap<String, Route>>>);

struct Route {
    lease: Weak<Assignment>,
    requesters: BTreeSet<u32>,
    local_worker: Option<(u32, u32)>,
}

fn choose(job: &BuildRequest, offers: &[(u32, BuildOffer)]) -> Option<Assignment> {
    let foreign = || offers.iter().filter(|(index, _)| *index != job.origin);
    if let Some((target, _)) = foreign().find(|(_, offer)| offer.hit) {
        return Some(Assignment {
            target: *target,
            reuse: true,
        });
    }
    let local = offers
        .iter()
        .find(|(i, _)| *i == job.origin)
        .map_or(0, |(_, offer)| offer.idle);
    let peer = foreign()
        .filter(|(_, offer)| offer.idle > 0)
        .max_by_key(|(_, offer)| (offer.idle, offer.memory));
    let cores = if job.cores == 1 { 1 } else { 2 };
    let target = match peer {
        Some((target, offer)) if !job.willing || local < offer.idle.min(cores) => *target,
        _ if job.willing => job.origin,
        _ => return None,
    };
    Some(Assignment {
        target,
        reuse: false,
    })
}

impl Routes {
    fn lookup(
        &self,
        job: &BuildRequest,
        offers: Option<&[(u32, BuildOffer)]>,
    ) -> Result<Option<Arc<Assignment>>, Status> {
        let mut routes = self.0.lock().map_err(|_| Status::internal("route lock"))?;
        let mut locked = BTreeSet::from([job.origin]);
        if let Some(route) = routes.get_mut(&job.drv)
            && let Some(active) = route.lease.upgrade()
        {
            route.requesters.insert(job.origin);
            if active.target != job.failed_target {
                return Ok(Some(active));
            }
            locked.extend(route.requesters.iter().copied());
        }
        let Some(offers) = offers else {
            return Ok(None);
        };
        routes.retain(|_, r| r.lease.strong_count() > 0);
        // After acceptance every subscriber holds its own output locks.
        let eligible: Vec<_> = offers
            .iter()
            .filter(|(index, _)| {
                job.failed_target == 0 || (*index != job.failed_target && !locked.contains(index))
            })
            .cloned()
            .collect();
        if job.failed_target != 0 && eligible.is_empty() {
            return Err(Status::unavailable("no independent builder for recovery"));
        }
        let worker = (job.origin, job.worker);
        // Nix can offer several ready derivations before it starts a declined local build.
        let local = routes
            .values()
            .filter(|r| r.local_worker == Some(worker))
            .count();
        let mut available = job.clone();
        available.willing &= local < job.local_slots as usize;
        let Some(next) = choose(&available, &eligible) else {
            return Ok(None);
        };
        let next = Arc::new(next);
        routes.insert(
            job.drv.clone(),
            Route {
                lease: Arc::downgrade(&next),
                requesters: locked,
                local_worker: (next.target == job.origin).then_some(worker),
            },
        );
        Ok(Some(next))
    }
}

pub(super) async fn capacity(cores: Option<u32>) -> Result<(BuildOffer, Child)> {
    let mut cmd = Command::new(std::env::current_exe()?);
    cmd.arg("native-capacity")
        .uid(1001)
        .gid(1001)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    if let Some(cpus) = cores {
        cmd.arg(if cpus == 0 { 2 } else { cpus }.to_string());
    }
    let mut child = cmd.spawn()?;
    let mut output = String::new();
    let pipe = child.stdout.take().context("missing capacity pipe")?;
    BufReader::new(pipe)
        .take(128)
        .read_line(&mut output)
        .await?;
    let (idle, memory) = output
        .trim()
        .split_once(' ')
        .context("cannot determine capacity")?;
    let offer = BuildOffer {
        idle: idle.parse()?,
        memory: memory.parse()?,
        hit: false,
    };
    if cores.is_none() || offer.idle == 0 {
        ensure!(child.wait().await?.success(), "capacity probe failed");
    } else if child.try_wait()?.is_some() {
        bail!("capacity reservation lost");
    }
    Ok((offer, child))
}

pub(super) fn registered(node: &Node, outputs: &[String]) -> Result<bool> {
    let db = Connection::open_with_flags(
        node.root.join("nix/var/nix/db/db.sqlite"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut lookup = db.prepare("SELECT 1 FROM ValidPaths WHERE path=?1")?;
    for path in outputs {
        if !lookup.exists([path])? {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Pool {
    pub(super) async fn inspect_local(&self, job: BuildRequest) -> Result<BuildOffer> {
        if self.index != job.origin as usize {
            let node = self.node.clone();
            if tokio::task::spawn_blocking(move || registered(&node, &job.outputs)).await?? {
                return Ok(BuildOffer {
                    hit: true,
                    ..Default::default()
                });
            }
        }
        Ok(capacity(None).await?.0)
    }

    async fn offers(&self, job: &BuildRequest) -> Vec<(u32, BuildOffer)> {
        join_all(
            self.peers
                .iter()
                .enumerate()
                .skip(1)
                .map(|(index, client)| async move {
                    let mut peer = client.clone();
                    let request = self.request(job.clone());
                    let reply = timeout(Duration::from_millis(650), peer.inspect(request))
                        .await
                        .ok()?
                        .ok()?;
                    Some((index as u32, reply.into_inner()))
                }),
        )
        .await
        .into_iter()
        .flatten()
        .collect()
    }

    pub(super) async fn assign(
        &self,
        job: BuildRequest,
    ) -> Result<Response<Stream<Assignment>>, Status> {
        let active = match self.routes.lookup(&job, None)? {
            Some(active) => active,
            None => {
                let offers = self.offers(&job).await;
                self.routes.lookup(&job, Some(&offers))?.ok_or_else(|| {
                    if offers.iter().any(|(index, _)| *index != job.origin) {
                        Status::resource_exhausted("builders occupied")
                    } else {
                        Status::unavailable("no ready builders")
                    }
                })?
            }
        };
        let (sender, receiver) = mpsc::channel(1);
        sender.try_send(Ok(*active)).map_err(unavailable)?;
        tokio::spawn(async move {
            sender.closed().await;
            drop(active);
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request(origin: u32, willing: bool) -> BuildRequest {
        BuildRequest {
            drv: "drv".into(),
            outputs: vec!["out".into()],
            origin,
            cores: 2,
            willing,
            local_slots: u32::from(willing),
            worker: 17,
            failed_target: 0,
        }
    }
    fn offers<const N: usize>(cpu: [u32; N]) -> Vec<(u32, BuildOffer)> {
        cpu.into_iter()
            .enumerate()
            .map(|(i, idle)| {
                (
                    (i + 1) as u32,
                    BuildOffer {
                        idle,
                        memory: 8 << 30,
                        hit: false,
                    },
                )
            })
            .collect()
    }
    #[test]
    fn prefer_reuse_then_locality_then_headroom() {
        let local = request(1, true);
        let busy = request(1, false);
        assert_eq!(choose(&local, &offers([2, 4, 8])).unwrap().target, 1);
        assert_eq!(choose(&local, &offers([1, 1, 1])).unwrap().target, 1);
        assert_eq!(choose(&local, &offers([1, 1, 2])).unwrap().target, 3);
        assert_eq!(choose(&local, &offers([0, 5, 4])).unwrap().target, 2);
        assert_eq!(choose(&busy, &offers([9, 5, 7])).unwrap().target, 3);
        assert!(choose(&busy, &offers([9, 0, 0])).is_none());
        let mut warm = offers([6, 0, 4]);
        warm[1].1.hit = true;
        let selection = choose(&local, &warm).unwrap();
        assert_eq!(selection.target, 2);
        assert!(selection.reuse);
    }

    #[test]
    fn account_for_local_acceptances_before_nix_starts_the_children() -> Result<()> {
        let routes = Routes::default();
        let mut job = request(1, true);
        let idle = offers([6, 4, 8]);
        let local = routes.lookup(&job, Some(&idle))?.unwrap();
        job.drv = "ready-two".into();
        let peer = routes.lookup(&job, Some(&idle))?.unwrap();
        assert_eq!((local.target, peer.target), (1, 3));
        job.drv = "independent".into();
        job.worker += 1;
        assert_eq!(routes.lookup(&job, Some(&idle))?.unwrap().target, 1);
        drop(local);
        job.worker -= 1;
        job.drv = "ready-three".into();
        assert_eq!(routes.lookup(&job, Some(&idle))?.unwrap().target, 1);
        Ok(())
    }

    #[test]
    fn recovery_never_targets_a_waiting_subscriber() -> Result<()> {
        let routes = Routes::default();
        let mut a = request(1, false);
        let first = routes.lookup(&a, Some(&offers([0, 2, 6])))?.unwrap();
        let mut b = request(2, false);
        let second = routes.lookup(&b, None)?.unwrap();
        assert_eq!(first.target, 3);
        assert_eq!(second.target, 3);
        a.failed_target = 3;
        b.failed_target = 3;
        assert_eq!(
            routes
                .lookup(&a, Some(&offers([8, 10, 12])))
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        assert!(routes.lookup(&a, Some(&offers([8, 10, 12, 0])))?.is_none());
        let replacement = routes
            .lookup(
                &a,
                Some(&[(
                    4,
                    BuildOffer {
                        idle: 2,
                        ..Default::default()
                    },
                )]),
            )?
            .unwrap();
        assert_eq!(replacement.target, 4);
        assert_eq!(routes.lookup(&b, None)?.unwrap().target, 4);
        Ok(())
    }

    #[test]
    fn route_survives_first_disconnect_then_can_move() -> Result<()> {
        let routes = Routes::default();
        let other = request(2, true);
        let a = routes
            .lookup(&request(1, true), Some(&offers([0, 1, 6])))?
            .unwrap();
        let b = routes.lookup(&other, Some(&offers([0, 9, 0])))?.unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        drop(a);
        assert_eq!(routes.lookup(&other, None)?.unwrap().target, 3);
        drop(b);
        assert!(routes.lookup(&other, None)?.is_none());
        assert_eq!(
            routes
                .lookup(&other, Some(&offers([5, 4, 2])))?
                .unwrap()
                .target,
            2
        );
        Ok(())
    }
}
