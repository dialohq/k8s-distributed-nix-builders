use anyhow::{Context, Result, ensure};
use std::{
    fs, io,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

pub(crate) const MIB: u64 = 1 << 20;
pub(crate) const GIB: u64 = 1024 * MIB;

#[derive(Debug, Clone, Copy)]
pub(super) struct Room {
    pub cpus: usize,
    pub idle: usize,
    pub memory: u64,
    pub pressure: f64,
}

pub(crate) fn reserve(total: u64) -> u64 {
    (total / 8).min(5 * GIB)
}

pub(crate) fn host_memory() -> Result<(u64, u64)> {
    let mem = fs::read_to_string("/proc/meminfo")?;
    Ok((
        number(&mem, "MemTotal:")? * 1024,
        number(&mem, "MemAvailable:")? * 1024,
    ))
}

pub(crate) fn memory_limit(path: &Path) -> Result<Option<u64>> {
    let mut limit = u64::MAX;
    for key in ["memory.max", "memory.high"] {
        if let Some(s) = read_optional(&path.join(key))? {
            if s.trim() != "max" {
                limit = limit.min(s.trim().parse()?);
            }
        }
    }
    Ok((limit != u64::MAX).then_some(limit))
}

fn read_optional(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(s) => Ok(Some(s)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| path.display().to_string()),
    }
}

pub(crate) fn number(text: &str, name: &str) -> Result<u64> {
    text.lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next()? == name).then(|| fields.next())?
        })
        .with_context(|| format!("missing {name}"))?
        .parse()
        .map_err(Into::into)
}

fn full_pressure(text: &str) -> Result<f64> {
    let value: f64 = text
        .lines()
        .find_map(|line| line.strip_prefix("full avg10="))
        .and_then(|line| line.split_whitespace().next())
        .context("missing memory PSI")?
        .parse()?;
    ensure!(value.is_finite() && value >= 0.0, "invalid memory PSI");
    Ok(value)
}

fn stalled_micros(text: &str) -> Result<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix("some "))
        .and_then(|line| {
            line.split_whitespace()
                .find_map(|s| s.strip_prefix("total="))
        })
        .context("missing memory stall counter")?
        .parse()
        .map_err(Into::into)
}

fn ticks(text: &str, mask: &libc::cpu_set_t) -> Result<(u64, u64)> {
    let (mut total, mut idle) = (0, 0);
    for line in text.lines().take_while(|line| line.starts_with("cpu")) {
        let mut cells = line.split_whitespace();
        let Some(cpu) = cells.next().and_then(|n| n[3..].parse::<usize>().ok()) else {
            continue;
        };
        if cpu >= libc::CPU_SETSIZE as usize || !unsafe { libc::CPU_ISSET(cpu, mask) } {
            continue;
        }
        for (i, cell) in cells.take(8).enumerate() {
            let time = cell.parse::<u64>()?;
            total += time;
            if i == 3 {
                idle += time;
            }
        }
    }
    ensure!(total > 0, "no CPUs in affinity mask");
    Ok((total, idle))
}

fn quota(value: &str) -> Result<Option<f64>> {
    let mut fields = value.split_whitespace();
    let limit = fields.next().context("missing cpu.max")?;
    if limit == "max" {
        return Ok(None);
    }
    let period: u64 = fields.next().context("missing CPU period")?.parse()?;
    let limit: u64 = limit.parse()?;
    ensure!(limit > 0 && period > 0, "invalid CPU quota");
    Ok(Some(limit as f64 / period as f64))
}

struct Limits {
    path: PathBuf,
    cpu: Option<(f64, u64)>,
    pool_stalls: Option<u64>,
}

impl Limits {
    fn new(path: &Path) -> Result<Self> {
        let cpu = match read_optional(&path.join("cpu.max"))?
            .as_deref()
            .map(quota)
            .transpose()?
            .flatten()
        {
            None => None,
            Some(limit) => Some((limit, Self::usage(path)?)),
        };
        let pool_stalls = if path.ends_with(crate::job_cgroup::JOBS) {
            read_optional(&path.join("memory.pressure"))?
                .as_deref()
                .map(stalled_micros)
                .transpose()?
        } else {
            None
        };
        Ok(Self {
            path: path.to_owned(),
            cpu,
            pool_stalls,
        })
    }

    fn usage(path: &Path) -> Result<u64> {
        number(&fs::read_to_string(path.join("cpu.stat"))?, "usage_usec")
    }

    fn apply(&self, room: &mut Room, elapsed: Duration) -> Result<()> {
        if let Some((quota, before)) = self.cpu {
            let used = Self::usage(&self.path)?.saturating_sub(before) as f64
                / elapsed.as_micros().max(1) as f64;
            room.cpus = room.cpus.min(quota.ceil() as usize);
            room.idle = room.idle.min((quota - used).ceil() as usize);
        }
        // Reservations cover the whole pool. A borrower's current share cannot
        // determine whether the next reservation fits.
        if self.path.ends_with(crate::job_cgroup::JOBS) {
            if let Some(before) = self.pool_stalls {
                let now = stalled_micros(&fs::read_to_string(self.path.join("memory.pressure"))?)?;
                let stalled = now.saturating_sub(before) as f64 / elapsed.as_micros().max(1) as f64;
                room.pressure = room.pressure.max(100.0 * stalled.min(1.0));
            }
            return Ok(());
        }
        if let Some(limit) = memory_limit(&self.path)? {
            let current: u64 = fs::read_to_string(self.path.join("memory.current"))?
                .trim()
                .parse()?;
            let inactive = number(
                &fs::read_to_string(self.path.join("memory.stat"))?,
                "inactive_file",
            )?;
            room.memory = room.memory.min(
                limit
                    .saturating_sub(current.saturating_sub(inactive))
                    .saturating_sub(reserve(limit)),
            );
        }
        if let Some(psi) = read_optional(&self.path.join("memory.pressure"))? {
            room.pressure = room.pressure.max(full_pressure(&psi)?);
        }
        Ok(())
    }
}

fn hierarchy(root: &Path, membership: &str) -> Result<Vec<Limits>> {
    let Some(relative) = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
    else {
        return Ok(vec![]);
    };
    // A cgroup namespace may expose only the container root.
    let mut leaf = root.to_path_buf();
    if relative.split('/').all(|c| c != ".." && c != ".") {
        let child = root.join(relative.trim_start_matches('/'));
        if child.is_dir() {
            leaf = crate::job_cgroup::pool_for(&child).unwrap_or(child);
        }
    }
    leaf.ancestors()
        .take_while(|p| p.starts_with(root))
        .map(Limits::new)
        .collect()
}

pub(super) fn sample(ceiling: Option<usize>) -> Result<Room> {
    measure(ceiling, 100)
}

pub(super) fn offer() -> Result<Room> {
    measure(None, 25)
}

fn measure(ceiling: Option<usize>, first_ms: u64) -> Result<Room> {
    let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&mask), &mut mask) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    let cpus = unsafe { libc::CPU_COUNT(&mask) } as usize;
    let limits = hierarchy(
        Path::new("/sys/fs/cgroup"),
        &fs::read_to_string("/proc/self/cgroup")?,
    )?;
    let (total, idle) = ticks(&fs::read_to_string("/proc/stat")?, &mask)?;
    let start = Instant::now();
    let mut room = Room {
        cpus,
        idle: 0,
        memory: u64::MAX,
        pressure: 0.0,
    };
    for ms in [first_ms, 400] {
        thread::sleep(Duration::from_millis(ms));
        let (now, free) = ticks(&fs::read_to_string("/proc/stat")?, &mask)?;
        let ticks = free.saturating_sub(idle) * cpus as u64;
        room.idle = cpus.min(ticks.div_ceil(now.saturating_sub(total).max(1)) as usize);
        if room.idle >= cpus.min(ceiling.unwrap_or(0)) {
            break;
        }
    }
    let (total, available) = host_memory()?;
    room.memory = available.saturating_sub(reserve(total));
    if let Some(psi) = read_optional(Path::new("/proc/pressure/memory"))? {
        room.pressure = full_pressure(&psi)?;
    }
    for limit in limits {
        limit.apply(&mut room, start.elapsed())?;
    }
    Ok(room)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn affinity_excludes_guest_time_and_unavailable_cores() -> Result<()> {
        let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe { libc::CPU_SET(1, &mut mask) };
        assert_eq!(
            ticks(
                "cpu  1 1 1 1\ncpu0 2 3 4 5\ncpu1 1 2 3 4 5 6 7 8 9 10\nintr 9",
                &mask
            )?,
            (36, 4)
        );
        Ok(())
    }
    #[test]
    fn respect_ancestor_limits_and_sibling_consumption() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let pod = dir.path().join("pod");
        let job = pod.join("builder/job");
        fs::create_dir_all(&job)?;
        fs::write(pod.join("cpu.max"), "250000 100000")?;
        fs::write(pod.join("cpu.stat"), "usage_usec 200000")?;
        fs::write(pod.join("memory.max"), (16 * GIB).to_string())?;
        fs::write(pod.join("memory.high"), (12 * GIB).to_string())?;
        fs::write(pod.join("memory.current"), (5 * GIB).to_string())?;
        fs::write(pod.join("memory.stat"), format!("inactive_file {}", GIB))?;
        fs::write(job.join("memory.max"), "max")?;
        fs::write(
            job.join("memory.pressure"),
            "some avg10=9.9\nfull avg10=1.5 avg60=2",
        )?;
        let limits = hierarchy(dir.path(), "0::/pod/builder/job")?;
        fs::write(pod.join("cpu.stat"), "usage_usec 2100000")?;
        let mut room = Room {
            cpus: 12,
            idle: 10,
            memory: 20 * GIB,
            pressure: 0.0,
        };
        for limit in limits {
            limit.apply(&mut room, Duration::from_secs(1))?;
        }
        assert_eq!(
            (room.cpus, room.idle, room.memory, room.pressure),
            (3, 1, 6 * GIB + GIB / 2, 1.5)
        );
        assert_eq!(reserve(64 * GIB), 5 * GIB);
        assert!(quota("1000 0").is_err());
        Ok(())
    }

    #[test]
    fn evaluation_and_remote_bids_see_the_same_pool_pressure() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let service = dir.path().join(crate::job_cgroup::SERVICE);
        let pool = dir.path().join(crate::job_cgroup::JOBS);
        let leaf = pool.join("arc-test");
        fs::create_dir(&service)?;
        fs::create_dir_all(&leaf)?;
        fs::write(leaf.join("memory.high"), GIB.to_string())?;
        fs::write(pool.join("memory.max"), (12 * GIB).to_string())?;
        let counter = pool.join("memory.pressure");
        for path in [service, leaf] {
            fs::write(
                &counter,
                "some avg10=0.0 total=2000\nfull avg10=0.0 total=0",
            )?;
            let relative = path.strip_prefix(dir.path())?;
            let limits = hierarchy(dir.path(), &format!("0::/{}", relative.display()))?;
            fs::write(
                &counter,
                "some avg10=0.0 total=4000\nfull avg10=0.0 total=0",
            )?;
            let mut room = Room {
                cpus: 12,
                idle: 5,
                memory: 11 * GIB,
                pressure: 0.0,
            };
            for limit in &limits {
                limit.apply(&mut room, Duration::from_millis(100))?;
            }
            assert_eq!((room.memory, room.pressure), (11 * GIB, 2.0));
            fs::write(
                &counter,
                "some avg10=20.0 total=4000\nfull avg10=0.0 total=0",
            )?;
            room.pressure = 0.0;
            for limit in hierarchy(dir.path(), &format!("0::/{}", relative.display()))? {
                limit.apply(&mut room, Duration::from_millis(25))?;
            }
            assert_eq!(room.pressure, 0.0);
        }
        Ok(())
    }
}
