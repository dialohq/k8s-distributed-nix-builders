//! The ARC pod owns one attachment; it never retries after sending JIT credentials.
use crate::online_rpc::{
    Config,
    wire::{runner_pool_client::RunnerPoolClient, *},
};
use anyhow::{Context, Result};
use futures_util::future::join_all;
use serde::Deserialize;
use std::{cmp::Reverse, fs, io::Write, path::PathBuf, time::Duration};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status, transport::Endpoint};

type Reservation = (mpsc::Sender<RunnerInput>, tonic::Streaming<RunnerEvent>);
type Token = tonic::metadata::MetadataValue<tonic::metadata::Ascii>;
const STANDBY_RECHECK: Duration = Duration::from_millis(1500);

async fn client(address: &str) -> Result<RunnerPoolClient<tonic::transport::Channel>, Status> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .map_err(|e| Status::invalid_argument(e.to_string()))?
        .connect_timeout(Duration::from_secs(5))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true);
    let channel = endpoint
        .connect()
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    Ok(RunnerPoolClient::new(channel))
}

async fn reserve(
    address: &str,
    id: &str,
    pool: &str,
    token: Token,
    max_attached: u64,
) -> Result<Reservation, Status> {
    let mut client = client(address).await?;
    let (sender, receiver) = mpsc::channel(2);
    sender
        .try_send(RunnerInput {
            message: Some(runner_input::Message::Claim(RunnerClaim {
                id: id.into(),
                pool: pool.into(),
                max_attached,
            })),
        })
        .map_err(|e| Status::internal(e.to_string()))?;
    let mut request = Request::new(ReceiverStream::new(receiver));
    request.metadata_mut().insert("authorization", token);
    let mut response = client.attach(request).await?.into_inner();
    if !response
        .message()
        .await?
        .is_some_and(|message| message.kind == runner_event::Kind::Reserved as i32)
    {
        return Err(Status::failed_precondition(
            "builder did not reserve a slot",
        ));
    }
    Ok((sender, response))
}

fn ci_score(hint: &RunnerCapacity) -> u64 {
    let stages = if hint.concurrent_build { 2 } else { 1 };
    u64::from(hint.workers) * stages
}

fn preference(hint: &RunnerCapacity) -> (u64, Reverse<u64>, u32) {
    (ci_score(hint), Reverse(hint.attached), hint.idle)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Placement {
    Ci,
    AvoidCi,
}

impl Placement {
    fn parse(value: &str) -> Result<Option<Self>> {
        match value {
            "spread" => Ok(None),
            "ci" => Ok(Some(Self::Ci)),
            "avoid-ci" => Ok(Some(Self::AvoidCi)),
            _ => anyhow::bail!("DISTRIBUTED_NIX_RUNNER_PLACEMENT must be spread, ci or avoid-ci"),
        }
    }

    fn rank(self, options: &mut [(&str, RunnerCapacity)]) {
        options.sort_by_key(|(_, hint)| Reverse(preference(hint)));
        if self == Self::AvoidCi
            && let Some((_, others)) = options.split_first_mut()
        {
            others.sort_by_key(|(_, hint)| (Reverse(hint.idle), hint.attached));
            options.rotate_left(1);
        }
    }
}

async fn sample_ci<'a>(
    nodes: &'a [String],
    token: &Token,
    budget: Duration,
) -> Vec<(&'a str, RunnerCapacity)> {
    let probes = nodes.iter().map(|address| async move {
        let probe = async {
            let mut request = Request::new(Empty {});
            request
                .metadata_mut()
                .insert("authorization", token.clone());
            client(address).await?.capacity(request).await
        };
        let hint = tokio::time::timeout(budget, probe)
            .await
            .ok()?
            .ok()?
            .into_inner();
        (hint.workers > 0).then_some((address.as_str(), hint))
    });
    join_all(probes).await.into_iter().flatten().collect()
}

pub(crate) async fn reserve_preferred<'a>(
    mut sample: impl AsyncFnMut() -> Vec<(&'a str, RunnerCapacity)>,
    placement: Placement,
    id: &str,
    pool: &str,
    token: &Token,
    budget: Duration,
) -> Option<(&'a str, Reservation)> {
    let mut resample = true;
    'measure: loop {
        let mut options = sample().await;
        placement.rank(&mut options);
        let count = options.len();
        let deadline = tokio::time::Instant::now() + budget;
        let mut standby = None;
        for (index, (address, hint)) in options.into_iter().enumerate() {
            let priority = match placement {
                Placement::Ci => ci_score(&hint),
                Placement::AvoidCi => u64::from(index + 1 < count),
            };
            if standby.is_some_and(|score| score > priority) {
                resample = false;
                eprintln!("Rechecking CI capacity after a standby conflict");
                tokio::time::sleep(STANDBY_RECHECK).await;
                continue 'measure;
            }
            let claim = reserve(
                address,
                id,
                pool,
                token.clone(),
                hint.attached.saturating_add(1),
            );
            match tokio::time::timeout_at(deadline, claim).await {
                Ok(Ok(slot)) => {
                    let label = match placement {
                        Placement::Ci => "CI",
                        Placement::AvoidCi => "Avoid-CI",
                    };
                    eprintln!(
                        "{label} placement: {} idle CPUs, {} evaluation workers, concurrent build: {}",
                        hint.idle, hint.workers, hint.concurrent_build
                    );
                    return Some((address, slot));
                }
                Ok(Err(status)) if resample && is_standby(&status) => {
                    standby = Some(priority);
                }
                _ => {}
            }
        }
        return None;
    }
}

fn is_standby(status: &Status) -> bool {
    status.code() == tonic::Code::Aborted && status.metadata().contains_key(crate::runner::STANDBY)
}

pub(crate) async fn choose<'a>(
    nodes: &'a [String],
    id: &str,
    pool: &str,
    token: &Token,
    waiting: &mut Vec<String>,
) -> Result<Option<(&'a str, Reservation)>> {
    let mut candidates: Vec<_> = nodes.iter().map(String::as_str).collect();
    let mut slow = Vec::new();
    let mut limit = if candidates.len() == 1 { 0 } else { 1 };
    let budget = Duration::from_millis(250);
    let mut started = tokio::time::Instant::now();
    let mut resample = true;
    while !candidates.is_empty() {
        let mut next = Vec::new();
        let mut next_limit = u64::MAX;
        let mut all_standby = true;
        let timeout = if limit == 0 {
            Duration::from_secs(5)
        } else {
            budget
        };
        for address in candidates {
            let claim = reserve(address, id, pool, token.clone(), limit);
            let result = match tokio::time::timeout(timeout, claim).await {
                Ok(result) => result,
                Err(_) if limit != 0 => {
                    slow.push(address);
                    continue;
                }
                Err(_) => Err(Status::deadline_exceeded("reservation timed out")),
            };
            match result {
                Ok(slot) => return Ok(Some((address, slot))),
                Err(status) if status.code() == tonic::Code::Aborted && limit != 0 => {
                    all_standby &= is_standby(&status);
                    let hint = status
                        .metadata()
                        .get(crate::runner::NEXT_LIMIT)
                        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                        .filter(|&value| value > limit)
                        .unwrap_or_else(|| limit.saturating_add(1));
                    next_limit = next_limit.min(hint);
                    next.push(address);
                }
                Err(status)
                    if matches!(
                        status.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::ResourceExhausted
                            | tonic::Code::Unimplemented
                            | tonic::Code::DeadlineExceeded
                    ) =>
                {
                    waiting.push(format!("{address}: {}", status.message()))
                }
                Err(status) => return Err(status.into()),
            }
        }
        // ARC can request a replacement before the assigned listener spawns Runner.Worker.
        if resample && all_standby && next.len() == nodes.len() && started.elapsed() < budget {
            resample = false;
            tokio::time::sleep(STANDBY_RECHECK).await;
            started = tokio::time::Instant::now();
            limit = 1;
        } else if next.len() <= 1 || next_limit == u64::MAX || started.elapsed() >= budget {
            next.append(&mut slow);
            limit = 0;
        } else {
            limit = next_limit;
        }
        candidates = next;
    }
    Ok(None)
}

#[derive(Deserialize)]
struct Pool {
    builders: Vec<String>,
    token_file: PathBuf,
}
struct Ready(PathBuf);
impl Drop for Ready {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub async fn run() -> Result<i32> {
    let file = std::env::var("DISTRIBUTED_NIX_ARC_CONFIG")
        .unwrap_or_else(|_| "/etc/distributed-nix/arc-client.json".into());
    let pool: Pool = serde_json::from_slice(&fs::read(file)?)?;
    let mut config = Config {
        nodes: pool.builders,
        index: 0,
        token_file: pool.token_file,
        pod_uid: None,
    };
    config.validate()?;
    let token: Token = format!("Bearer {}", config.token()?).parse()?;
    let id = std::env::var("DISTRIBUTED_NIX_POD_UID")?;
    let pool = std::env::var("DISTRIBUTED_NIX_RUNNER_POOL").unwrap_or_default();
    let placement = match std::env::var("DISTRIBUTED_NIX_RUNNER_PLACEMENT") {
        Ok(value) => Placement::parse(&value)?,
        Err(std::env::VarError::NotPresent) => None,
        Err(e) => return Err(e.into()),
    };
    let jit = std::env::var("ACTIONS_RUNNER_INPUT_JITCONFIG")
        .context("ARC did not supply JIT configuration")?;
    let agent = std::env::var("GITHUB_ACTIONS_RUNNER_EXTRA_USER_AGENT").unwrap_or_default();
    let ready = Ready("/run/distributed-nix-arc-client/ready".into());
    fs::create_dir_all(ready.0.parent().unwrap())?;
    let _ = fs::remove_file(&ready.0);
    let offset = id.bytes().fold(0usize, |hash, b| {
        hash.wrapping_mul(31).wrapping_add(b as usize)
    }) % config.nodes.len();
    config.nodes.rotate_left(offset);
    let mut terminate = signal(SignalKind::terminate())?;
    let stopping = async {
        tokio::select! { _ = tokio::signal::ctrl_c() => (), _ = terminate.recv() => () }
    };
    tokio::pin!(stopping);
    eprintln!("Waiting for a warm Nix builder");
    let mut last_wait = Vec::new();
    loop {
        let mut waiting = Vec::new();
        let find = async {
            if let Some(placement) = placement.filter(|_| config.nodes.len() > 1) {
                let budget = Duration::from_millis(350);
                let probe = || sample_ci(&config.nodes, &token, budget);
                if let Some(slot) =
                    reserve_preferred(probe, placement, &id, &pool, &token, budget).await
                {
                    return Ok(Some(slot));
                }
            }
            choose(&config.nodes, &id, &pool, &token, &mut waiting).await
        };
        let reservation = tokio::select! {
            _ = &mut stopping => return Ok(143),
            result = find => result?,
        };
        if let Some((address, (sender, mut response))) = reservation {
            sender
                .send(RunnerInput {
                    message: Some(runner_input::Message::Start(RunnerStart {
                        jit_config: jit.clone(),
                        user_agent: agent.clone(),
                    })),
                })
                .await?;
            eprintln!("Attached to {address}");
            loop {
                let message = tokio::select! {
                    _ = &mut stopping => return Ok(143),
                    message = response.message() => message?.context("builder disconnected before reporting completion")?,
                };
                match runner_event::Kind::try_from(message.kind)? {
                    runner_event::Kind::Started => fs::write(&ready.0, b"")?,
                    runner_event::Kind::Output => std::io::stdout().write_all(&message.output)?,
                    runner_event::Kind::Exited => return Ok(message.exit_code),
                    runner_event::Kind::Reserved => anyhow::bail!("duplicate reservation"),
                }
            }
        }
        if waiting != last_wait {
            eprintln!("Builder availability: {}", waiting.join("; "));
            last_wait = waiting;
        }
        tokio::select! { _ = &mut stopping => return Ok(143), _ = tokio::time::sleep(Duration::from_secs(1)) => () }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_is_explicit() {
        assert_eq!(Placement::parse("spread").unwrap(), None);
        assert_eq!(Placement::parse("ci").unwrap(), Some(Placement::Ci));
        assert_eq!(
            Placement::parse("avoid-ci").unwrap(),
            Some(Placement::AvoidCi)
        );
        assert!(Placement::parse("unknown").is_err());
    }

    #[test]
    fn avoid_ci_moves_only_the_preferred_builder_to_the_end() {
        let hint = |idle, workers, concurrent_build| RunnerCapacity {
            idle,
            workers,
            concurrent_build,
            attached: 0,
        };
        let mut options = [
            ("small", hint(2, 2, true)),
            ("busy", hint(4, 4, true)),
            ("large", hint(8, 6, true)),
            ("limited-memory", hint(9, 6, false)),
        ];
        Placement::AvoidCi.rank(&mut options);
        assert_eq!(
            options.each_ref().map(|x| x.0),
            ["limited-memory", "busy", "small", "large"]
        );
        Placement::Ci.rank(&mut options);
        assert_eq!(
            options.each_ref().map(|x| x.0),
            ["large", "busy", "limited-memory", "small"]
        );
        Placement::AvoidCi.rank(&mut options[..1]);
        assert_eq!(options[0].0, "large");
        Placement::AvoidCi.rank(&mut []);
    }

    #[test]
    fn prefers_parallel_work_but_accounts_for_busy_cpus_and_attachments() {
        let score = |idle, workers, concurrent_build, attached| {
            preference(&RunnerCapacity {
                idle,
                workers,
                concurrent_build,
                attached,
            })
        };
        assert!(score(5, 5, true, 1) > score(9, 6, false, 1));
        assert!(score(9, 6, false, 1) > score(2, 2, true, 0));
        assert!(score(6, 6, true, 0) > score(12, 6, true, 1));
        assert!(score(12, 6, true, 1) > score(6, 6, true, 1));
    }
}
