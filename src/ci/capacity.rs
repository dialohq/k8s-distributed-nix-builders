use super::headroom::{self, GIB, Room};
use crate::util::Lock;
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::BTreeSet,
    env, fs, io,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process, thread,
    time::{Duration, Instant},
};

const PER_WORKER: u64 = GIB / 4;
const PER_JOB: u64 = 2 * GIB;

#[derive(Clone, Copy, Debug)]
pub(super) enum Request {
    Evaluate { ceiling: usize, base: u64 },
    Build { single_core: bool },
    NixEval,
    Launch,
}

#[derive(Default, Debug, PartialEq)]
struct Booked {
    cpus: usize,
    starting: usize,
    bytes: u64,
    waiting: BTreeSet<u64>,
}

#[derive(Debug, PartialEq)]
pub(super) struct Grant {
    pub count: usize,
    pub cores: usize,
}

impl Request {
    fn grant(self, room: Room, booked: &Booked) -> Option<Grant> {
        let free = room
            .cpus
            .saturating_sub(booked.cpus)
            .min(room.idle.saturating_sub(booked.starting));
        if free == 0 || room.pressure >= 1.0 {
            return None;
        }
        let memory = room.memory.saturating_sub(booked.bytes);
        let (count, cores) = match self {
            Self::Evaluate { ceiling, base } => {
                let workers = memory.saturating_sub(base) / PER_WORKER;
                (free.min(ceiling).min(workers as usize), 0)
            }
            Self::NixEval if memory < PER_JOB => return None,
            Self::NixEval => (1, 1),
            Self::Launch | Self::Build { .. } => {
                let slots = (memory / PER_JOB) as usize;
                if slots == 0 {
                    return None;
                }
                if matches!(self, Self::Build { single_core: true }) {
                    (slots.min(free).min(4), 1)
                } else {
                    let jobs = slots.min(free.div_ceil(4));
                    (jobs, free.div_ceil(2 * jobs).min((PER_JOB / GIB) as usize))
                }
            }
        };
        (count > 0).then_some(Grant { count, cores })
    }
}

fn directory() -> Result<PathBuf> {
    let uid = unsafe { libc::geteuid() };
    let dir = env::var_os("DISTRIBUTED_NIX_CAPACITY_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(format!("/tmp/distributed-nix-ci-{uid}")));
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    let stat = fs::symlink_metadata(&dir)?;
    ensure!(
        stat.is_dir() && stat.uid() == uid && stat.mode() & 0o022 == 0,
        "unsafe reservation directory {}",
        dir.display()
    );
    Ok(dir)
}

fn process_file(path: &Path, file: &str) -> Result<PathBuf> {
    let pid: u32 = path
        .file_stem()
        .and_then(|s| s.to_str())
        .context("no reservation PID")?
        .parse()?;
    Ok(Path::new("/proc").join(pid.to_string()).join(file))
}

fn launching(path: &Path) -> Result<bool> {
    // nix run, shell and develop can exec a long-lived command with the same PID.
    match fs::read_link(process_file(path, "exe")?) {
        Ok(exe) => Ok(exe.file_name().is_some_and(|s| s == "nix" || s == "iets")),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) || e.raw_os_error() == Some(libc::ESRCH) =>
        {
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

fn reservations(dir: &Path) -> Result<Booked> {
    let mut booked = Booked::default();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let kind = path.extension().and_then(|v| v.to_str());
        if !matches!(kind, Some("lease" | "build" | "launch" | "waiting")) {
            continue;
        }
        ensure!(entry.file_type()?.is_file(), "invalid reservation type");
        if let Some(_stale) = Lock::try_exclusive(&path)? {
            if kind != Some("launch") || !launching(&path)? {
                fs::remove_file(path)?;
                continue;
            }
        }
        if kind == Some("waiting") {
            let ticket = path
                .file_stem()
                .and_then(|v| v.to_str())
                .context("invalid queue ticket")?;
            booked.waiting.insert(ticket.parse()?);
            continue;
        }
        let text = fs::read_to_string(&path)?;
        let (amount, width) = text.split_once(' ').context("invalid reservation")?;
        let amount: u64 = amount.parse()?;
        let width: usize = width.trim().parse()?;
        let (bytes, cpus) = if kind != Some("lease") {
            (
                amount.saturating_mul(PER_JOB),
                (amount as usize).saturating_mul(width),
            )
        } else {
            let rss = match fs::read_to_string(process_file(&path, "statm")?) {
                Ok(stat) => stat
                    .split_whitespace()
                    .nth(1)
                    .context("no RSS")?
                    .parse::<u64>()?
                    .saturating_mul(unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64),
                Err(e)
                    if e.kind() == io::ErrorKind::NotFound
                        || e.raw_os_error() == Some(libc::ESRCH) =>
                {
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            (amount.saturating_sub(rss), width)
        };
        booked.bytes = booked.bytes.saturating_add(bytes);
        booked.cpus = booked.cpus.saturating_add(cpus);
        if entry.metadata()?.modified()?.elapsed().unwrap_or_default() < Duration::from_secs(1) {
            booked.starting = booked.starting.saturating_add(cpus);
        }
    }
    Ok(booked)
}

fn remote_room(room: Room, booked: &Booked) -> (usize, u64) {
    let memory = room.memory.saturating_sub(booked.bytes);
    if memory < PER_JOB || room.pressure >= 1.0 || !booked.waiting.is_empty() {
        return (0, memory);
    }
    let free = room
        .cpus
        .saturating_sub(booked.cpus)
        .min(room.idle.saturating_sub(booked.starting));
    (free, memory)
}

pub(crate) fn remote_capacity(cores: Option<usize>) -> Result<((usize, u64), Option<Lock>)> {
    let dir = directory()?;
    let room = match cores {
        None => headroom::offer()?,
        Some(_) => headroom::sample(None)?,
    };
    let _guard = Lock::acquire(&dir.join("lock"), false)?;
    let (free, memory) = remote_room(room, &reservations(&dir)?);
    let Some(ceiling) = cores.filter(|_| free > 0) else {
        return Ok(((free, memory), None));
    };
    let width = free.min(ceiling).min((PER_JOB / GIB) as usize);
    ensure!(width > 0, "missing build cores");
    let path = dir.join(format!("{}.build", process::id()));
    let lease = Lock::try_exclusive(&path)?.context("duplicate remote reservation")?;
    fs::write(&path, format!("1 {width}"))?;
    Ok(((width, memory), Some(lease)))
}

fn reserve(
    dir: &Path,
    room: Room,
    request: Request,
    pid: u32,
    ticket: &mut Option<(u64, Lock)>,
) -> Result<Option<(Grant, Lock)>> {
    let _guard = Lock::acquire(&dir.join("lock"), false)?;
    let booked = reservations(dir)?;
    let mut grant = request.grant(room, &booked);
    if matches!(request, Request::Build { .. }) {
        if booked.waiting.first() != ticket.as_ref().map(|(n, _)| n) {
            grant = None;
        }
        if grant.is_none() && ticket.is_none() {
            let n = booked
                .waiting
                .last()
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                .context("build queue overflow")?;
            let lock = Lock::try_exclusive(&dir.join(format!("{n}.waiting")))?
                .context("duplicate queue ticket")?;
            *ticket = Some((n, lock));
        }
    }
    let Some(grant) = grant else {
        return Ok(None);
    };
    let (suffix, a, b) = match request {
        Request::Evaluate { base, .. } => {
            ("lease", base + PER_WORKER * grant.count as u64, grant.count)
        }
        Request::Build { .. } | Request::NixEval => ("build", grant.count as u64, grant.cores),
        Request::Launch => ("launch", grant.count as u64, grant.cores),
    };
    let path = dir.join(format!("{pid}.{suffix}"));
    let lease = Lock::try_exclusive(&path)?.context("duplicate reservation")?;
    fs::write(&path, format!("{a} {b}"))?;
    *ticket = None;
    Ok(Some((grant, lease)))
}

fn split(room: Room, booked: &Booked, ceiling: usize, bases: u64) -> Option<(usize, usize)> {
    let request = Request::Evaluate {
        ceiling,
        base: bases.checked_add(PER_JOB)?,
    };
    let workers = request.grant(room, booked)?.count;
    (workers >= 4).then_some((workers / 2, workers.div_ceil(2)))
}

pub(super) fn eval_split(ceiling: usize, config: &super::Config) -> Result<Option<(usize, usize)>> {
    if ceiling < 4 {
        return Ok(None);
    }
    let bases = config
        .eval_memory_mib
        .checked_add(config.base_memory_mib)
        .and_then(|n| n.checked_mul(headroom::MIB))
        .context("oversized evaluator budgets")?;
    let room = headroom::sample(None)?;
    let dir = directory()?;
    let _guard = Lock::acquire(&dir.join("lock"), false)?;
    Ok(split(room, &reservations(&dir)?, ceiling, bases))
}

pub(super) fn acquire(label: &str, request: Request) -> Result<(Grant, Lock)> {
    let dir = directory()?;
    let start = Instant::now();
    let mut report = Duration::ZERO;
    let mut ticket = None;
    loop {
        let room = headroom::sample(match request {
            Request::Evaluate { ceiling, .. } => Some(ceiling),
            _ => None,
        })?;
        let grant = reserve(&dir, room, request, process::id(), &mut ticket)?;
        let elapsed = start.elapsed();
        if grant.is_some() || elapsed >= report {
            let detail = match &grant {
                Some((Grant { count, cores: 0 }, _)) => format!("{count} workers"),
                Some((Grant { count, cores }, _)) => format!("{count} jobs x {cores} cores"),
                None => "waiting".to_owned(),
            };
            super::report(format_args!(
                "capacity {label}: {detail}, {}/{} idle CPUs, {:.1} GiB after reserve, memory PSI {}%, wait {:.2}s",
                room.idle,
                room.cpus,
                room.memory as f64 / GIB as f64,
                room.pressure,
                elapsed.as_secs_f64()
            ));
            report = elapsed + Duration::from_secs(15);
        }
        if let Some(reserved) = grant {
            return Ok(reserved);
        }
        if elapsed > Duration::from_secs(600) {
            bail!("insufficient capacity for {label} after 10 minutes");
        }
        let cap = if ticket.is_some() {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(2)
        };
        thread::sleep((Duration::from_millis(100) + elapsed / 10).min(cap));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn remote_builds_share_reservations_and_yield_to_local_waiters() {
        let mut booked = Booked {
            cpus: 2,
            starting: 1,
            bytes: PER_JOB,
            ..Default::default()
        };
        assert_eq!(remote_room(ROOM, &booked), (10, ROOM.memory - PER_JOB));
        assert_eq!(remote_room(Room { idle: 2, ..ROOM }, &booked).0, 1);
        assert_eq!(
            remote_room(
                Room {
                    memory: 2 * PER_JOB - 1,
                    ..ROOM
                },
                &booked
            )
            .0,
            0
        );
        assert_eq!(
            remote_room(
                Room {
                    pressure: 1.0,
                    ..ROOM
                },
                &booked
            )
            .0,
            0
        );
        booked.waiting.insert(1);
        assert_eq!(remote_room(ROOM, &booked).0, 0);
    }

    use super::*;
    const ROOM: Room = Room {
        cpus: 12,
        idle: 12,
        memory: 25 * GIB,
        pressure: 0.0,
    };
    const BUILD: Request = Request::Build { single_core: false };
    const EVAL: Request = Request::Evaluate {
        ceiling: 6,
        base: 8 * GIB + GIB / 2,
    };

    #[test]
    fn memory_pressure_and_cpu_ceilings() {
        let none = Booked::default();
        assert_eq!(
            BUILD.grant(
                Room {
                    memory: PER_JOB,
                    ..ROOM
                },
                &none
            ),
            Some(Grant { count: 1, cores: 2 })
        );
        for n in 0..=10 {
            let room = Room {
                memory: 8 * GIB + GIB / 2 + n * PER_WORKER,
                ..ROOM
            };
            assert_eq!(
                EVAL.grant(room, &none).map_or(0, |g| g.count),
                (n as usize).min(6)
            );
        }
        for r in [BUILD, EVAL, Request::NixEval, Request::Launch] {
            assert_eq!(r.grant(Room { idle: 0, ..ROOM }, &none), None);
            assert_eq!(
                r.grant(
                    Room {
                        pressure: 1.0,
                        ..ROOM
                    },
                    &none
                ),
                None
            );
            assert_eq!(
                r.grant(
                    Room {
                        memory: GIB,
                        ..ROOM
                    },
                    &none
                ),
                None
            );
        }
        for (idle, jobs, cores) in [(12, 3, 2), (6, 2, 2), (2, 1, 1)] {
            assert_eq!(
                BUILD.grant(Room { idle, ..ROOM }, &none),
                Some(Grant { count: jobs, cores })
            );
        }
        assert_eq!(
            Request::NixEval.grant(ROOM, &none),
            Some(Grant { count: 1, cores: 1 })
        );
        assert_eq!(Request::Launch.grant(ROOM, &none), BUILD.grant(ROOM, &none));
        let small = Request::Build { single_core: true };
        for idle in 0..13 {
            for slots in 0..7 {
                let room = Room {
                    idle,
                    memory: slots * PER_JOB,
                    ..ROOM
                };
                let n = 4.min(idle).min(slots as usize);
                assert_eq!(
                    small.grant(room, &none),
                    (n > 0).then_some(Grant { count: n, cores: 1 })
                );
            }
        }
    }

    #[test]
    fn concurrent_groups_share_the_worker_limit_and_leave_one_build_slot() {
        let none = Booked::default();
        let bases = 10 * GIB;
        let need = bases + PER_JOB + 4 * PER_WORKER;
        assert_eq!(split(ROOM, &none, 6, bases), Some((3, 3)));
        assert_eq!(split(ROOM, &none, 5, bases), Some((2, 3)));
        assert_eq!(split(ROOM, &none, 3, bases), None);
        assert_eq!(
            split(
                Room {
                    memory: need,
                    ..ROOM
                },
                &none,
                6,
                bases
            ),
            Some((2, 2))
        );
        let booked = Booked {
            bytes: PER_JOB,
            ..Booked::default()
        };
        assert_eq!(
            split(
                Room {
                    memory: need,
                    ..ROOM
                },
                &booked,
                6,
                bases
            ),
            None
        );
        for room in [
            Room {
                memory: need - 1,
                ..ROOM
            },
            Room { idle: 3, ..ROOM },
            Room {
                pressure: 1.0,
                ..ROOM
            },
        ] {
            assert_eq!(split(room, &none, 6, bases), None);
        }
    }

    #[test]
    fn shared_leases_and_crash_cleanup() -> Result<()> {
        // A concurrent fork in the test harness can retain a lock until its child execs.
        const CHILD: &str = "DISTRIBUTED_NIX_LEASE_TEST";
        if env::var_os(CHILD).is_none() {
            let child = process::Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "ci::capacity::tests::shared_leases_and_crash_cleanup",
                ])
                .env(CHILD, "1")
                .output()?;
            ensure!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
                "{child:?}"
            );
            return Ok(());
        }
        let temp = tempfile::tempdir()?;
        let dir = temp.path();
        let pid = process::id();
        let room = Room { idle: 3, ..ROOM };
        let (grant, build) = reserve(dir, room, BUILD, pid, &mut None)?.unwrap();
        assert_eq!(grant, Grant { count: 1, cores: 2 });
        let (grant, eval) = reserve(dir, room, EVAL, pid, &mut None)?.unwrap();
        assert_eq!(grant.count, 1);
        assert!(reserve(dir, room, BUILD, pid + 1, &mut None)?.is_none());
        let booked = reservations(dir)?;
        assert_eq!(booked.starting, 3);
        assert!(booked.bytes > PER_JOB);
        drop((build, eval));
        assert_eq!(reservations(dir)?, Booked::default());
        let room = Room {
            memory: 9 * GIB + GIB / 2,
            ..ROOM
        };
        let (grant, eval) = reserve(dir, room, EVAL, pid, &mut None)?.unwrap();
        assert_eq!(grant.count, 4);
        assert!(reserve(dir, room, BUILD, pid, &mut None)?.is_none());
        drop(eval);
        assert_eq!(reservations(dir)?, Booked::default());
        let (mut first, mut second, mut third) = (None, None, None);
        let free = Room {
            idle: 9,
            memory: 10 * GIB,
            ..ROOM
        };
        let scarce = Room {
            memory: GIB,
            ..ROOM
        };
        assert!(reserve(dir, scarce, BUILD, pid, &mut first)?.is_none());
        assert!(reserve(dir, free, BUILD, pid + 1, &mut second)?.is_none());
        assert!(reserve(dir, free, BUILD, pid + 2, &mut third)?.is_none());
        assert!(reserve(dir, free, BUILD, pid + 1, &mut second)?.is_none());
        let (grant, hold) = reserve(dir, free, BUILD, pid, &mut first)?.unwrap();
        assert_eq!(grant, Grant { count: 3, cores: 2 });
        assert!(first.is_none());
        drop(second);
        let (grant, last) = reserve(dir, free, BUILD, pid + 2, &mut third)?.unwrap();
        assert_eq!(grant, Grant { count: 1, cores: 2 });
        drop((hold, last));
        assert_eq!(reservations(dir)?, Booked::default());
        Ok(())
    }
}
