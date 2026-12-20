use super::*;
use anyhow::bail;
use build_event::Kind;
use std::{
    fs::{self, File},
    os::{fd::AsRawFd, unix::fs::PermissionsExt},
};
use tokio::{
    net::UnixListener,
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::{sleep, timeout},
};

pub(super) fn event(kind: Kind, data: impl Into<Vec<u8>>) -> BuildEvent {
    BuildEvent {
        kind: kind as i32,
        data: data.into(),
    }
}

fn rejection_reply(job: &BuildRequest, status: &Status) -> Kind {
    // A decline lets every subscriber build locally. A postponement releases
    // the Nix output locks and asks for a new assignment.
    if status.code() == tonic::Code::ResourceExhausted && job.failed_target == 0 {
        Kind::Postpone
    } else {
        Kind::Decline
    }
}

async fn hook_closed(socket: &mut UnixStream) -> Result<()> {
    let mut byte = [0];
    ensure!(socket.read(&mut byte).await? == 0, "unexpected hook data");
    Ok(())
}

pub(super) struct Export {
    pub uri: String,
    _proxy: crate::transport::Proxy,
    _dir: tempfile::TempDir,
}

pub(crate) struct Broker(tokio::task::JoinHandle<()>);
impl Drop for Broker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Pool {
    pub(super) fn proxy(&self, from: usize) -> Result<Export> {
        let dir = tempfile::tempdir_in(&self.node.base)?;
        let file = dir.path().join("store.sock");
        let proxy = self.export(from)?.proxy(&file)?;
        let relative = file.strip_prefix(&self.node.base)?;
        Ok(Export {
            uri: format!("unix:///run/distributed-nix/{}", relative.display()),
            _dir: dir,
            _proxy: proxy,
        })
    }

    pub(crate) fn listen(&self) -> Result<Option<Broker>> {
        if self.index == 0 || self.peers.len() < 3 {
            return Ok(None);
        }
        let file = self.node.base.join("dispatch.sock");
        if file.try_exists()? {
            fs::remove_file(&file)?;
        }
        let listener = UnixListener::bind(&file)?;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
        let pool = self.clone();
        let limit = Arc::new(Semaphore::new(64));
        Ok(Some(Broker(tokio::spawn(async move {
            let mut active = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((connection, _)) = accepted else { break };
                        if connection.peer_cred().map(|u| u.uid()).ok() != Some(0) {
                            continue;
                        }
                        let Ok(permit) = limit.clone().try_acquire_owned() else { continue };
                        let pool = pool.clone();
                        active.spawn(async move {
                            let _permit = permit;
                            if let Err(e) = pool.handle(connection).await {
                                eprintln!("Nix scheduler: {e:#}");
                            }
                        });
                    }
                    _ = active.join_next(), if !active.is_empty() => (),
                }
            }
        }))))
    }

    async fn handle(&self, mut socket: UnixStream) -> Result<()> {
        let mut job: BuildRequest = timeout(SETUP, read_frame(&mut socket)).await??;
        job.origin = self.index as u32;
        self.validate(&job)?;
        let assignment = timeout(SETUP, async {
            let mut stream = self.peers[0]
                .clone()
                .place(self.request(job.clone()))
                .await?
                .into_inner();
            let assigned = stream
                .message()
                .await?
                .ok_or_else(|| Status::unavailable("no assignment"))?;
            Ok::<_, Status>((stream, assigned))
        })
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("placement timed out")));
        let (lease, assigned) = match assignment {
            Ok(reply) => reply,
            Err(status) => {
                write_frame(&mut socket, &event(rejection_reply(&job, &status), [])).await?;
                return Ok(());
            }
        };
        let target = assigned.target as usize;
        if target == self.index {
            if !job.willing {
                write_frame(&mut socket, &event(Kind::Postpone, [])).await?;
                return Ok(());
            }
            let held = output_lock(&self.node, &job)?;
            write_frame(&mut socket, &event(Kind::Decline, [])).await?;
            drop(socket);
            if let Some(lock) = held {
                wait_for_local_build(&lock).await?;
            }
        } else {
            let (send, recv) = mpsc::channel(2);
            send.try_send(BuildInput {
                request: Some(job.clone()),
                inputs: vec![],
            })?;
            let mut peer = self.peers.get(target).context("unknown builder")?.clone();
            let request = self.request(ReceiverStream::new(recv));
            let ready = timeout(SETUP, async {
                let mut stream = peer.execute(request).await?.into_inner();
                match stream.message().await? {
                    Some(first) if first.kind == Kind::Reserved as i32 => Ok(stream),
                    _ => Err(Status::unavailable("builder stopped before reservation")),
                }
            })
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("reservation timed out")));
            let mut work = match ready {
                Ok(work) => work,
                Err(status) => {
                    let reply = rejection_reply(&job, &status);
                    if reply == Kind::Decline {
                        eprintln!("builder {} could not reserve {}", target - 1, job.drv);
                    }
                    write_frame(&mut socket, &event(reply, [])).await?;
                    return Ok(());
                }
            };
            write_frame(
                &mut socket,
                &event(Kind::Reserved, (target - 1).to_string()),
            )
            .await?;
            let inputs: BuildInput = read_frame(&mut socket).await?;
            send.send(inputs).await?;
            drop(send);
            loop {
                let message = tokio::select! {
                    result = hook_closed(&mut socket) => return result,
                    result = work.message() => match result {
                        Ok(Some(message)) => message,
                        _ => event(Kind::Interrupted, b"builder disconnected\n"),
                    },
                };
                match Kind::try_from(message.kind)? {
                    Kind::Output => write_frame(&mut socket, &message).await?,
                    Kind::Failed => {
                        write_frame(&mut socket, &message).await?;
                        break;
                    }
                    Kind::Interrupted => {
                        write_frame(&mut socket, &message).await?;
                        hook_closed(&mut socket).await?;
                        break;
                    }
                    Kind::Built => {
                        let export = self.proxy(target)?;
                        write_frame(&mut socket, &event(Kind::Built, export.uri.as_bytes()))
                            .await?;
                        hook_closed(&mut socket).await?;
                        break;
                    }
                    _ => bail!("unexpected builder event"),
                }
            }
        }
        drop(lease);
        Ok(())
    }
}

// Nix closes its build-hook request pipe before all locally declined builds finish.
// It holds the original .lock inode exclusively through output registration.
pub(super) fn output_lock(node: &Node, job: &BuildRequest) -> Result<Option<File>> {
    let path = node
        .root
        .join(format!("{}.lock", job.outputs[0].trim_start_matches('/')));
    match File::open(path) {
        Ok(file) if locked(&file)? => Ok(Some(file)),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn locked(lock: &File) -> Result<bool> {
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
        return Ok(false);
    }
    let e = std::io::Error::last_os_error();
    if e.kind() == std::io::ErrorKind::WouldBlock {
        return Ok(true);
    }
    Err(e.into())
}

pub(super) async fn wait_for_local_build(lock: &File) -> Result<()> {
    while locked(lock)? {
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn hook_completion_requires_eof() -> Result<()> {
        let (mut broker, hook) = UnixStream::pair()?;
        drop(hook);
        hook_closed(&mut broker).await?;
        let (mut broker, mut hook) = UnixStream::pair()?;
        hook.write_all(b"x").await?;
        assert!(hook_closed(&mut broker).await.is_err());
        Ok(())
    }

    #[test]
    fn capacity_races_rejoin_the_pool_even_with_local_slots() {
        let busy = Status::resource_exhausted("busy");
        let offline = Status::unavailable("offline");
        for (local_slots, willing) in [(0, false), (1, false), (1, true)] {
            let job = BuildRequest {
                local_slots,
                willing,
                ..Default::default()
            };
            assert_eq!(rejection_reply(&job, &busy), Kind::Postpone);
            assert_eq!(rejection_reply(&job, &offline), Kind::Decline);
        }
        let retry = BuildRequest {
            failed_target: 2,
            ..Default::default()
        };
        assert_eq!(rejection_reply(&retry, &busy), Kind::Decline);
    }

    #[test]
    fn local_lease_tracks_the_original_output_lock() -> Result<()> {
        let temp = tempfile::NamedTempFile::new()?;
        let held = temp.as_file();
        assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX) }, 0);
        let observer = File::open(temp.path())?;
        fs::remove_file(temp.path())?;
        let _replacement = crate::util::Lock::acquire(temp.path(), false)?;
        assert!(locked(&observer)?);
        assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_UN) }, 0);
        assert!(!locked(&observer)?);
        assert!(locked(&File::open(temp.path())?)?);
        Ok(())
    }
}
