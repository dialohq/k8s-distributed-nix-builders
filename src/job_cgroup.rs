//! Service processes and managed jobs stay inside the builder container.
mod budget;

use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::{Read, Seek},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};

const MOUNT: &str = "/run/distributed-nix-cgroups";
pub(crate) const SERVICE: &str = "distributed-nix-service";
pub(crate) const JOBS: &str = "distributed-nix-jobs";

pub(crate) fn pool_for(leaf: &Path) -> Option<PathBuf> {
    let parent = leaf.parent()?;
    if leaf.ends_with(SERVICE) {
        let jobs = parent.join(JOBS);
        return jobs.is_dir().then_some(jobs);
    }
    parent.ends_with(JOBS).then(|| parent.to_owned())
}

pub(crate) fn prepare() -> Result<PathBuf> {
    let mount = Path::new(MOUNT);
    let container = parent(mount)?;
    budget::start(mount, &container)
}

pub(crate) fn jobs() -> Result<PathBuf> {
    let leaf = membership(Path::new(MOUNT))?;
    Ok(pool_for(&leaf).unwrap_or(leaf))
}

pub fn parent(mountpoint: &Path) -> Result<PathBuf> {
    fs::create_dir_all(mountpoint)?;
    crate::linux::mount(None, mountpoint, Some("cgroup2"), 0, None)?;
    membership(mountpoint)
}

pub(crate) fn membership(mountpoint: &Path) -> Result<PathBuf> {
    let membership = fs::read_to_string("/proc/self/cgroup")?;
    let relative = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .context("workers require cgroup v2")?;
    ensure!(
        relative.starts_with('/') && !relative.split('/').any(|s| s == ".."),
        "invalid cgroup path"
    );
    let parent = mountpoint.join(relative.trim_start_matches('/'));
    ensure!(
        parent.join("cgroup.procs").is_file(),
        "container cgroup unavailable"
    );
    Ok(parent)
}

pub struct Group {
    path: PathBuf,
}
impl Group {
    pub fn new(parent: &Path, id: &str) -> Result<Self> {
        ensure!(
            !id.is_empty()
                && id.len() <= 100
                && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'),
            "invalid job ID"
        );
        let path = parent.join(format!("arc-{id}"));
        fs::create_dir(&path)?;
        if !path.join("cgroup.kill").is_file() {
            fs::remove_dir(&path)?;
            anyhow::bail!("ARC requires kernel cgroup.kill support");
        }
        if parent.ends_with(JOBS) {
            if let Err(error) = budget::initialize(&path) {
                let _ = fs::remove_dir(&path);
                return Err(error);
            }
        }
        Ok(Self { path })
    }

    pub(crate) fn oom_killed(&self) -> bool {
        fs::read_to_string(self.path.join("memory.events")).is_ok_and(|events| {
            crate::ci::headroom::number(&events, "oom_kill").is_ok_and(|n| n > 0)
        })
    }

    pub fn attach(&self, command: &mut tokio::process::Command, unprivileged: bool) -> Result<()> {
        let membership = fs::OpenOptions::new()
            .write(true)
            .open(self.path.join("cgroup.procs"))?;
        // Only async-signal-safe syscalls run between fork and exec.
        unsafe {
            command.pre_exec(move || {
                if libc::write(membership.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1 {
                    return Err(std::io::Error::last_os_error());
                }
                if unprivileged
                    && (libc::setgroups(0, std::ptr::null()) != 0
                        || libc::setgid(1001) != 0
                        || libc::setuid(1001) != 0)
                {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        fs::write(self.path.join("cgroup.kill"), "1")?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut events = fs::File::open(path.join("cgroup.events"))?;
            loop {
                events.rewind()?;
                let mut state = String::new();
                events.read_to_string(&mut state)?;
                if state.lines().any(|line| line == "populated 0") {
                    break;
                }
                let mut descriptor = libc::pollfd {
                    fd: events.as_raw_fd(),
                    events: libc::POLLPRI | libc::POLLERR,
                    revents: 0,
                };
                if unsafe { libc::poll(&mut descriptor, 1, -1) } < 0 {
                    let error = std::io::Error::last_os_error();
                    if error.kind() != std::io::ErrorKind::Interrupted {
                        return Err(error.into());
                    }
                }
            }
            fn remove(path: &Path) -> Result<()> {
                for entry in fs::read_dir(path)? {
                    let entry = entry?;
                    if entry.file_type()?.is_dir() {
                        remove(&entry.path())?;
                    }
                }
                fs::remove_dir(path)?;
                Ok(())
            }
            remove(&path)
        })
        .await??;
        Ok(())
    }
}
impl Drop for Group {
    fn drop(&mut self) {
        let _ = fs::write(self.path.join("cgroup.kill"), "1");
    }
}
