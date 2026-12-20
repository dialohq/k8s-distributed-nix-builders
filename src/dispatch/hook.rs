//! Nix 2.33 build-hook protocol. The parent owns the locks on every output.
use super::{FRAME, LOCAL, SOCKET, read_frame, write_frame};
use crate::{
    native, online,
    online_rpc::wire::{BuildEvent, BuildInput, BuildRequest, build_event::Kind},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use std::{
    fs::File,
    io::{self, BufRead, Read, Write},
    os::fd::FromRawFd,
    path::Path,
    time::Duration,
};
use tokio::{
    net::UnixStream,
    time::{Instant, sleep_until, timeout},
};

fn number(reader: &mut impl Read) -> Result<u64> {
    let mut buf = [0; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

fn string(reader: &mut impl Read) -> Result<Vec<u8>> {
    let n: usize = number(reader)?.try_into()?;
    ensure!(n <= FRAME, "invalid Nix string length");
    let mut buf = vec![0; n.next_multiple_of(8)];
    reader.read_exact(&mut buf)?;
    buf.truncate(n);
    Ok(buf)
}

fn strings(reader: &mut impl Read) -> Result<Vec<String>> {
    let count = number(reader)?;
    ensure!(count <= 1_000_000, "invalid Nix string count");
    let mut size = 0;
    (0..count)
        .map(|_| {
            let s = String::from_utf8(string(reader)?)?;
            size += s.len() + 10;
            ensure!(size <= FRAME, "Nix input set too large");
            Ok(s)
        })
        .collect()
}

#[derive(Default)]
struct Settings {
    disabled: bool,
    cores: u32,
    local_slots: u32,
    timeout: u64,
    max_silent_time: u64,
}

impl Settings {
    fn read(reader: &mut impl Read) -> Result<Self> {
        let mut settings = Self::default();
        while number(reader)? != 0 {
            let name = string(reader)?;
            let value = string(reader)?;
            match &name[..] {
                b"builders" => settings.disabled = value.is_empty(),
                b"cores" => settings.cores = std::str::from_utf8(&value)?.parse()?,
                b"max-jobs" => settings.local_slots = std::str::from_utf8(&value)?.parse()?,
                b"timeout" => settings.timeout = std::str::from_utf8(&value)?.parse()?,
                b"max-silent-time" => {
                    settings.max_silent_time = std::str::from_utf8(&value)?.parse()?
                }
                _ => (),
            }
        }
        Ok(settings)
    }
}

async fn propose(request: &BuildRequest) -> Result<(UnixStream, BuildEvent)> {
    let mut channel = UnixStream::connect(SOCKET).await?;
    write_frame(&mut channel, request).await?;
    let event = read_frame(&mut channel).await?;
    Ok((channel, event))
}

async fn deadline(start: Instant, seconds: u64) {
    if seconds > 0
        && let Some(at) = start.checked_add(Duration::from_secs(seconds))
    {
        sleep_until(at).await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn remote(
    mut channel: UnixStream,
    mut job: BuildRequest,
    host: u32,
    reader: &mut impl Read,
    settings: &Settings,
) -> Result<()> {
    let inputs = BuildInput {
        request: None,
        inputs: strings(reader)?,
    };
    let _requested = strings(reader)?;
    write_frame(&mut channel, &inputs).await?;
    // Nix's build-hook contract reserves fd 4 for untrusted build output.
    let mut log = unsafe { File::from_raw_fd(4) };
    let started = Instant::now();
    let mut last_output = started;
    loop {
        let next = tokio::select! {
            biased;
            _ = deadline(started, settings.timeout) => {
                writeln!(log, "remote build timed out after {}s", settings.timeout)?;
                bail!("remote build timed out for {}", job.drv);
            }
            _ = deadline(last_output, settings.max_silent_time) => {
                writeln!(log, "remote build timed out after {}s of silence", settings.max_silent_time)?;
                bail!("remote build timed out for {}", job.drv);
            }
            event = read_frame(&mut channel) => event,
        };
        let event: BuildEvent = match next {
            Ok(event) => event,
            Err(error) if error.downcast_ref::<io::Error>().is_some() => {
                super::broker::event(Kind::Interrupted, b"worker connection closed\n")
            }
            Err(error) => return Err(error),
        };
        match Kind::try_from(event.kind)? {
            Kind::Output => {
                log.write_all(&event.data)?;
                last_output = Instant::now();
            }
            Kind::Interrupted if job.failed_target == 0 => {
                log.write_all(&event.data)?;
                job.failed_target = host + 1;
                job.willing = false;
                job.local_slots = 0;
                let (replacement, event) = timeout(Duration::from_secs(3), propose(&job)).await??;
                ensure!(
                    event.kind == Kind::Reserved as i32,
                    "no replacement for builder-{host}"
                );
                let next: u32 = std::str::from_utf8(&event.data)?.parse()?;
                ensure!(next != host, "replacement is the failed builder");
                writeln!(
                    log,
                    "builder-{host} interrupted, retrying on builder-{next}"
                )?;
                channel = replacement;
                write_frame(&mut channel, &inputs).await?;
            }
            Kind::Interrupted | Kind::Failed => {
                log.write_all(&event.data)?;
                bail!("remote build failed for {}", job.drv);
            }
            Kind::Built => {
                let source = String::from_utf8(event.data)?;
                let input = json!({"drv":job.drv,"outputs":job.outputs,"source":source});
                native::call(18, Path::new(LOCAL), &serde_json::to_vec(&input)?)?;
                return Ok(());
            }
            _ => bail!("invalid worker reply"),
        }
    }
}

pub async fn run() -> Result<()> {
    let mut reader = io::stdin().lock();
    let settings = Settings::read(&mut reader)?;
    let available = !settings.disabled && Path::new(SOCKET).exists();
    while !reader.fill_buf()?.is_empty() {
        ensure!(string(&mut reader)? == b"try", "invalid Nix build request");
        let willing = number(&mut reader)? != 0;
        let _platform = string(&mut reader)?;
        let drv = String::from_utf8(string(&mut reader)?)?;
        let features = strings(&mut reader)?;
        if !available {
            eprintln!("# decline-permanently");
            break;
        }
        if !features.is_empty() {
            eprintln!("# decline");
            continue;
        }
        let outputs: Vec<String> = serde_json::from_value(native::call(
            16,
            Path::new(LOCAL),
            &serde_json::to_vec(&json!({"drv":drv}))?,
        )?)?;
        if outputs.is_empty() {
            eprintln!("# decline");
            continue;
        }
        let request = BuildRequest {
            drv,
            outputs,
            origin: 0,
            cores: settings.cores,
            willing,
            local_slots: settings.local_slots,
            worker: unsafe { libc::getppid() } as u32,
            failed_target: 0,
        };
        let decision = timeout(Duration::from_secs(3), propose(&request)).await;
        let Ok(Ok((channel, event))) = decision else {
            eprintln!("builder pool unavailable, using local Nix");
            eprintln!("# decline-permanently");
            break;
        };
        match Kind::try_from(event.kind)? {
            Kind::Decline => eprintln!("# decline"),
            Kind::Postpone => eprintln!("# postpone"),
            Kind::Reserved => {
                let host: u32 = std::str::from_utf8(&event.data)?.parse()?;
                let uid = std::env::var("DISTRIBUTED_NIX_POD_UID").context("builder identity")?;
                let group = online::group(
                    Path::new("/run/distributed-nix"),
                    Path::new("/"),
                    Some(&uid),
                )?;
                group.activate()?;
                eprintln!("# accept\nbuilder-{host}");
                return remote(channel, request, host, &mut reader, &settings).await;
            }
            _ => bail!("invalid scheduling decision"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn field(value: &[u8]) -> Vec<u8> {
        let mut result = (value.len() as u64).to_le_bytes().to_vec();
        result.extend_from_slice(value);
        result.resize(result.len().next_multiple_of(8), 0);
        result
    }
    #[test]
    fn disabled_builders_keep_no_build_probes_local() -> Result<()> {
        let mut wire = vec![];
        for (key, value) in [
            ("cores", "2"),
            ("builders", ""),
            ("max-jobs", "0"),
            ("timeout", "91"),
            ("max-silent-time", "19"),
            ("unknown", "123456789"),
        ] {
            wire.extend(1u64.to_le_bytes());
            wire.extend(field(key.as_bytes()));
            wire.extend(field(value.as_bytes()));
        }
        wire.extend(0u64.to_le_bytes());
        wire.extend(field(b"try"));
        let mut reader = wire.as_slice();
        let settings = Settings::read(&mut reader)?;
        assert!(settings.local_slots == 0 && settings.disabled);
        assert_eq!(settings.cores, 2);
        assert_eq!((settings.timeout, settings.max_silent_time), (91, 19));
        assert_eq!(string(&mut reader)?, b"try");
        assert!(string(&mut u64::MAX.to_le_bytes().as_slice()).is_err());
        assert!(strings(&mut 1u64.to_le_bytes().as_slice()).is_err());
        Ok(())
    }
}
