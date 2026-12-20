use super::{JOBS, SERVICE};
use crate::ci::headroom::{MIB, host_memory, memory_limit, number, reserve};
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeSet,
    fs,
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

const PERIOD: Duration = Duration::from_millis(250);
const QUANTUM: u64 = 16 * MIB;

fn delegate(container: &Path) -> Result<PathBuf> {
    let service = container.join(SERVICE);
    let pool = container.join(JOBS);
    fs::create_dir(&service)?;
    fs::write(service.join("cgroup.procs"), "0")?;
    if std::process::id() != 1 {
        fs::write(service.join("cgroup.procs"), "1")?;
    }
    // A Kubernetes exec probe can still be exiting the container's root cgroup.
    for attempt in 0.. {
        match fs::write(container.join("cgroup.subtree_control"), "+cpu +memory") {
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) && attempt < 50 => {
                thread::sleep(Duration::from_millis(100));
            }
            result => {
                result.context("delegate builder CPU and memory controllers")?;
                break;
            }
        }
    }
    fs::create_dir(&pool)?;
    fs::write(pool.join("cgroup.subtree_control"), "+cpu +memory")?;
    Ok(pool)
}

pub(super) fn start(mount: &Path, container: &Path) -> Result<PathBuf> {
    ensure!(
        std::process::id() == 1
            || (unsafe { libc::getppid() } == 1
                && fs::read_to_string("/proc/1/comm")?.trim() == "tini"
                && fs::read_to_string("/proc/1/cgroup")?
                    == fs::read_to_string("/proc/self/cgroup")?),
        "job budgets require the builder's private PID namespace"
    );
    let pool = delegate(container)?;
    let ancestors: Vec<_> = container
        .ancestors()
        .take_while(|p| p.starts_with(mount))
        .map(Path::to_owned)
        .collect();
    let mut active = BTreeSet::new();
    tick(&pool, &ancestors, &mut active)?;
    let jobs = pool.clone();
    thread::Builder::new()
        .name("job-budgets".into())
        .spawn(move || {
            let mut failed = false;
            loop {
                thread::sleep(PERIOD);
                match tick(&jobs, &ancestors, &mut active) {
                    Err(err) => {
                        if !failed {
                            eprintln!("cannot update job budgets: {err:#}");
                        }
                        failed = true;
                    }
                    Ok(()) if failed => {
                        eprintln!("job budget updates resumed");
                        failed = false;
                    }
                    Ok(()) => {}
                }
            }
        })?;
    Ok(pool)
}

// MemAvailable already includes reclaimable file pages. tmpfs is counted as file.
fn resident(path: &Path) -> Result<u64> {
    let current: u64 = fs::read_to_string(path.join("memory.current"))?
        .trim()
        .parse()?;
    let stat = fs::read_to_string(path.join("memory.stat"))?;
    Ok(current.saturating_sub(number(&stat, "file")?.saturating_sub(number(&stat, "shmem")?)))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Budget {
    high: u64,
    max: u64,
}

impl Budget {
    fn new(total: u64, capacity: u64) -> Self {
        let guard = reserve(total);
        let floor = guard.min(256 * MIB);
        Self {
            high: capacity.saturating_sub(guard).max(floor),
            max: capacity.saturating_sub(guard / 2).max(floor),
        }
    }

    fn measure(used: u64, ancestors: &[PathBuf]) -> Result<Self> {
        let (total, available) = host_memory()?;
        let mut bounds = Self::new(total, total.min(available.saturating_add(used)));
        for path in ancestors {
            if let Some(limit) = memory_limit(path)? {
                let outside = resident(path)?.saturating_sub(used);
                let bound = Self::new(limit, limit.saturating_sub(outside));
                bounds.high = bounds.high.min(bound.high);
                bounds.max = bounds.max.min(bound.max);
            }
        }
        Ok(bounds)
    }
}

fn write(path: &Path, file: &str, value: u64) -> Result<()> {
    let filename = path.join(file);
    fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&filename)?
        .write_all(value.to_string().as_bytes())
        .with_context(|| format!("update {}", filename.display()))
}

fn hard_limit(old: u64, target: u64, used: u64) -> u64 {
    let cushion = (target / 16).clamp(QUANTUM, 512 * MIB);
    let safe = (used + cushion).div_ceil(QUANTUM) * QUANTUM;
    (target / QUANTUM * QUANTUM).max(safe.min(old))
}

fn setting(path: &Path, name: &str) -> Result<u64> {
    let text = fs::read_to_string(path.join(name))?;
    match text.trim() {
        "max" => Ok(u64::MAX),
        n => n.parse().with_context(|| format!("read {name}")),
    }
}

fn apply_max(path: &Path, target: u64, used: u64) -> Result<u64> {
    let old = setting(path, "memory.max")?;
    let max = hard_limit(old, target, used);
    if max != old {
        write(path, "memory.max", max)?;
    }
    Ok(max)
}

fn update(path: &Path, name: &str, value: u64) -> Result<()> {
    if setting(path, name)? != value {
        write(path, name, value)?;
    }
    Ok(())
}

pub(super) fn initialize(path: &Path) -> Result<()> {
    fs::write(path.join("memory.oom.group"), "1")?;
    let parent = path.parent().context("missing job pool")?;
    let max: u64 = fs::read_to_string(parent.join("memory.max"))?
        .trim()
        .parse()?;
    write(path, "memory.max", max)?;
    write(path, "memory.high", (512 * MIB).min(max))
}

struct Job {
    path: PathBuf,
    used: u64,
    idle: bool,
}

impl Job {
    fn read(path: PathBuf, active: &mut BTreeSet<PathBuf>) -> Result<Self> {
        let used = resident(&path)?;
        let idle = crate::runner::listening(&path, active);
        Ok(Self { path, used, idle })
    }

    fn need(&self) -> u64 {
        self.used + if self.idle { 128 * MIB } else { 0 }
    }

    fn apply(&self, budget: Budget) -> Result<()> {
        let max = apply_max(&self.path, budget.max, self.used)?;
        let high = budget.high.max(QUANTUM) / QUANTUM * QUANTUM;
        update(&self.path, "memory.high", high.min(max))?;
        update(&self.path, "cpu.weight", if self.idle { 10 } else { 100 })
    }
}

fn shares(jobs: &[Job], budget: Budget) -> Vec<Budget> {
    let used: u64 = jobs.iter().map(|j| j.used).sum();
    let demand: u64 = jobs.iter().map(Job::need).sum();
    let active = jobs.iter().filter(|j| !j.idle).count() as u64;
    let spare = budget.high.saturating_sub(demand) / active.max(1);
    jobs.iter()
        .map(|job| {
            let high = if demand > budget.high {
                (u128::from(job.need()) * u128::from(budget.high) / u128::from(demand)) as u64
            } else {
                job.need() + if job.idle { 0 } else { spare }
            };
            let max = budget.max.saturating_sub(used - job.used);
            Budget { high, max }
        })
        .collect()
}

fn removed(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<io::Error>()
        .is_some_and(|e| matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENODEV)))
}

fn tick(pool: &Path, ancestors: &[PathBuf], active: &mut BTreeSet<PathBuf>) -> Result<()> {
    active.retain(|path| path.is_dir());
    let used = resident(pool)?;
    let budget = Budget::measure(used, ancestors)?;
    apply_max(pool, budget.max, used)?;
    let mut result = Ok(());
    let mut jobs = Vec::new();
    for entry in fs::read_dir(pool)? {
        let entry = entry?;
        if !entry.file_name().as_encoded_bytes().starts_with(b"arc-") {
            continue;
        }
        match Job::read(entry.path(), active) {
            Ok(job) => jobs.push(job),
            Err(error) if removed(&error) => continue,
            Err(error) => result = Err(error.context(format!("sample {}", entry.path().display()))),
        }
    }
    for (job, share) in jobs.iter().zip(shares(&jobs, budget)) {
        if let Err(error) = job.apply(share) {
            if !removed(&error) {
                result = Err(error.context(format!("update {}", job.path.display())));
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ci::headroom::GIB;

    #[test]
    fn newly_created_leaves_are_updated_even_when_a_sibling_fails() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let pool = tmp.path();
        let bad = pool.join("arc-bad");
        let good = pool.join("arc-good");
        for dir in [pool, &bad, &good] {
            fs::create_dir_all(dir)?;
            fs::write(dir.join("memory.current"), "0")?;
            fs::write(dir.join("memory.stat"), "file 0\nshmem 0")?;
            fs::write(dir.join("memory.max"), "max")?;
            fs::write(dir.join("memory.high"), "max")?;
            fs::write(dir.join("cpu.weight"), "1")?;
        }
        fs::write(bad.join("memory.high"), "invalid")?;
        let mut active = BTreeSet::from([pool.join("arc-removed")]);
        let error = tick(pool, &[], &mut active).unwrap_err();
        assert!(active.is_empty());
        assert!(format!("{error:#}").contains("arc-bad"));
        assert!(setting(&good, "memory.high")? < u64::MAX);
        assert!(setting(&good, "memory.max")? < u64::MAX);
        assert_eq!(setting(&good, "cpu.weight")?, 100);
        fs::write(bad.join("memory.high"), "max")?;
        tick(pool, &[], &mut active)?;
        assert!(setting(&bad, "memory.high")? < u64::MAX);
        Ok(())
    }
    fn active(used: u64) -> Job {
        Job {
            path: PathBuf::new(),
            used,
            idle: false,
        }
    }

    #[test]
    fn lend_unused_memory_and_recover_it_when_a_job_finishes() {
        let room = Budget::new(64 * GIB, 25 * GIB);
        let mut jobs = vec![active(8 * GIB)];
        assert_eq!(shares(&jobs, room), [room]);
        jobs.extend([active(2 * GIB), active(GIB)]);
        let limits = shares(&jobs, room);
        assert_eq!(
            limits.iter().map(|b| b.high).collect::<Vec<_>>(),
            [11 * GIB, 5 * GIB, 4 * GIB]
        );
        for (limit, job) in limits.iter().zip(&jobs) {
            assert_eq!(limit.max - job.used, room.max - 11 * GIB);
        }
        let pressure = shares(&jobs, Budget::new(64 * GIB, 14 * GIB));
        assert!(pressure.iter().map(|b| b.high).sum::<u64>() <= 9 * GIB);
        assert!(
            pressure
                .iter()
                .zip(&jobs)
                .all(|(budget, job)| budget.high < job.used)
        );
        jobs.truncate(1);
        assert_eq!(shares(&jobs, room), [room]);
    }

    #[test]
    fn listeners_do_not_claim_an_active_share() {
        let mut jobs = vec![active(GIB)];
        jobs.extend((0..6).map(|_| Job {
            idle: true,
            ..active(128 * MIB)
        }));
        let shares = shares(&jobs, Budget::new(64 * GIB, 21 * GIB));
        assert_eq!(shares[0].high, 14 * GIB + 512 * MIB);
        assert!(shares[1..].iter().all(|s| s.high == 256 * MIB));
    }

    #[test]
    fn protect_residents_without_raising_the_ceiling_for_a_runaway() {
        let first = hard_limit(16 * GIB, 6 * GIB, 8 * GIB);
        assert!(first > 8 * GIB && first < 9 * GIB);
        assert_eq!(hard_limit(first, 6 * GIB, first), first);
        assert_eq!(hard_limit(first, 6 * GIB, 3 * GIB), 6 * GIB);
        assert_eq!(hard_limit(first, 18 * GIB, 3 * GIB), 18 * GIB);
    }

    #[test]
    fn charge_tmpfs_but_do_not_double_count_file_cache() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let pool = tmp.path().join("jobs");
        fs::create_dir(&pool)?;
        fs::write(pool.join("memory.current"), (7 * GIB).to_string())?;
        fs::write(
            pool.join("memory.stat"),
            format!("file {}\nshmem {}\n", 4 * GIB, GIB),
        )?;
        assert_eq!(resident(&pool)?, 4 * GIB);
        Ok(())
    }
}
