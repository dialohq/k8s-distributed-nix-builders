//! ARC admission and nix-fast-build adapters.
mod capacity;
pub(crate) mod headroom;
mod plan;
pub(crate) use capacity::remote_capacity;

use anyhow::{Context, Result, bail, ensure};
use capacity::Request;
use headroom::MIB;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    env,
    ffi::{OsStr, OsString},
    fs,
    os::unix::process::CommandExt,
    path::PathBuf,
    process::{Command, Stdio},
};

const CONFIG: &str = "DISTRIBUTED_NIX_CI_CONFIG";
const PLAN: &str = "DISTRIBUTED_NIX_CI_PLAN";
const BASE: &str = "DISTRIBUTED_NIX_CI_BASE";

#[derive(Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Config {
    workers: usize,
    #[serde(rename = "evalMemoryMiB")]
    eval_memory_mib: u64,
    #[serde(rename = "baseMemoryMiB")]
    base_memory_mib: u64,
    selected_checks: BTreeSet<String>,
    required_checks: BTreeSet<String>,
    single_core_checks: BTreeSet<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            workers: 6,
            eval_memory_mib: 8704,
            base_memory_mib: 8704,
            selected_checks: BTreeSet::new(),
            required_checks: BTreeSet::new(),
            single_core_checks: BTreeSet::new(),
        }
    }
}

impl Config {
    fn from_env() -> Result<Self> {
        let config: Self = match env::var(CONFIG) {
            Ok(raw) => serde_json::from_str(&raw)?,
            Err(env::VarError::NotPresent) => Self::default(),
            Err(e) => return Err(e.into()),
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.workers > 0 && self.eval_memory_mib > 0 && self.base_memory_mib > 0,
            "invalid CI capacity configuration"
        );
        for name in self
            .selected_checks
            .iter()
            .chain(&self.required_checks)
            .chain(&self.single_core_checks)
        {
            ensure!(plan::valid_name(name), "invalid check name: {name}");
        }
        Ok(())
    }
}

fn report(message: std::fmt::Arguments<'_>) {
    use std::io::Write;
    // Multiple clients share the runner's stderr pipe.
    let _ = std::io::stderr().write_all(format!("{message}\n").as_bytes());
}

fn executable(subcommand: &str) -> Result<String> {
    let path = env::current_exe()?;
    let path = path.to_str().context("non-UTF8 executable path")?;
    Ok(format!("{} {subcommand}", crate::util::sh(path)))
}

fn take(args: &mut Vec<String>, option: &str) -> Result<Option<String>> {
    let Some(i) = args.iter().position(|v| v == option) else {
        return Ok(None);
    };
    ensure!(i + 1 < args.len(), "missing value for {option}");
    args.remove(i);
    Ok(Some(args.remove(i)))
}

fn ci(mut args: Vec<String>) -> Result<()> {
    let usage = "distributed-nix ci --flake PATH#checks.SYSTEM [--config FILE] [--base-flake PATH#checks.SYSTEM] [--plan FILE]";
    if args.iter().any(|a| a == "--help") {
        println!("{usage}");
        return Ok(());
    }
    let flake = take(&mut args, "--flake")?.context(usage)?;
    let plan = take(&mut args, "--plan")?;
    let base = take(&mut args, "--base-flake")?;
    let config: Config = match take(&mut args, "--config")? {
        Some(file) => serde_json::from_slice(&fs::read(file)?)?,
        None => Config::from_env()?,
    };
    ensure!(args.is_empty(), "{usage}");
    config.validate()?;
    ensure!(
        base.is_some() != config.selected_checks.is_empty(),
        "--base-flake and selectedChecks must be provided together"
    );
    let mut cmd = Command::new("nix-fast-build");
    cmd.env_remove(BASE).env_remove(PLAN);
    if let Some(path) = plan {
        cmd.env(PLAN, std::path::absolute(path)?);
    }
    if let Some(base) = base {
        cmd.env(BASE, base);
    }
    cmd.env(CONFIG, serde_json::to_string(&config)?).args([
        "--no-nom",
        "--max-jobs",
        &std::thread::available_parallelism()?.to_string(),
        "--nix",
        &executable("ci-nix")?,
        "--nix-eval-jobs",
        &executable("ci-eval")?,
        "--eval-workers",
        &config.workers.to_string(),
        "--eval-max-memory-size",
        "0",
        "--option",
        "accept-flake-config",
        "false",
        "--option",
        "eval-cache",
        "false",
        "--flake",
        &flake,
    ]);
    Err(cmd.exec().into())
}

fn nix() -> Command {
    Command::new(env::var_os("DISTRIBUTED_NIX_REAL_NIX").unwrap_or_else(|| "nix".into()))
}

fn option<'a>(args: &'a [OsString], name: &str) -> Option<&'a OsStr> {
    args.windows(2)
        .find(|a| a[0] == name)
        .map(|a| a[1].as_os_str())
}

fn supplied(args: &[OsString], name: &str) -> bool {
    args.iter().any(|a| {
        a == name
            || a.to_str()
                .and_then(|v| v.split_once('='))
                .is_some_and(|(key, _)| key == name)
    })
}

fn job_limit(args: &[OsString]) -> bool {
    supplied(args, "--max-jobs")
        || args
            .iter()
            .any(|a| a.to_str().is_some_and(|v| v.starts_with("-j")))
}

fn nix_subcommand(mut args: &[OsString]) -> Option<&str> {
    loop {
        let first = args.first()?.to_str()?;
        let n = match first {
            "--option" => 3,
            "--experimental-features"
            | "--extra-experimental-features"
            | "--store"
            | "--eval-store"
            | "--log-format" => 2,
            "--impure" | "--show-trace" | "--no-warn-dirty" | "--offline" | "-L"
            | "--print-build-logs" | "--quiet" | "-v" | "--verbose" => 1,
            "flake" if args.get(1).is_some_and(|v| v == "check") => return Some("flake check"),
            _ => return Some(first),
        };
        args = args.get(n..)?;
    }
}

fn nix_command(args: &[OsString], managed: bool) -> Result<()> {
    let command = nix_subcommand(args).unwrap_or_default();
    let pass = || Err(nix().args(args).exec().into());
    let end = args
        .iter()
        .position(|a| a == "--" || a == "--command" || a == "-c")
        .unwrap_or(args.len());
    let flags = &args[..end];
    if flags
        .iter()
        .any(|a| a == "--help" || a == "--dry-run" || a == "--version")
        || job_limit(flags)
        || supplied(flags, "--cores")
        || flags
            .windows(2)
            .any(|p| p[0] == "--option" && (p[1] == "max-jobs" || p[1] == "cores"))
    {
        return pass();
    }
    let label = option(flags, "--out-link")
        .and_then(OsStr::to_str)
        .unwrap_or(command);
    let request = match command {
        "build" if managed => {
            let config = Config::from_env()?;
            // Only a local realisation can bypass admission. Keep the requested output links.
            let hit = nix()
                .args(args)
                .args(["--max-jobs", "0", "--no-substitute", "--builders", ""])
                .stderr(Stdio::null())
                .status()?;
            if hit.success() {
                report(format_args!("capacity {label}: local hit"));
                return Ok(());
            }
            let single_core = label
                .strip_prefix("result-")
                .is_some_and(|name| config.single_core_checks.contains(name));
            Request::Build { single_core }
        }
        "build" | "print-dev-env" | "flake check" => Request::Build { single_core: false },
        "eval" => Request::NixEval,
        "develop" | "shell" | "run" => Request::Launch,
        _ => return pass(),
    };
    let (grant, lease) = capacity::acquire(label, request)?;
    if !matches!(request, Request::Launch) {
        lease.inherit()?;
    }
    Err(nix()
        .args([
            "--max-jobs",
            &grant.count.to_string(),
            "--cores",
            &grant.cores.to_string(),
        ])
        .args(args)
        .exec()
        .into())
}

fn develop(args: &[OsString]) -> Result<()> {
    let usage = "distributed-nix develop FLAKE --command PROGRAM [ARGS...]";
    if args == ["--help"] {
        println!("{usage}");
        return Ok(());
    }
    ensure!(
        args.len() >= 3 && !args[0].as_encoded_bytes().starts_with(b"-") && args[1] == "--command",
        "{usage}"
    );
    let config = Config::from_env()?;
    let (grant, _lease) = capacity::acquire("develop", Request::Launch)?;
    let workers = config.workers.min(grant.count * grant.cores);
    Err(Command::new("iets")
        .args([
            "nix",
            "--iets-option",
            "nix-fallback",
            "never",
            "--iets-option",
            "workers",
            &workers.to_string(),
            "--max-jobs",
            &grant.count.to_string(),
            "--cores",
            &grant.cores.to_string(),
            "develop",
        ])
        .args(args)
        .exec()
        .into())
}

fn iets(mut args: Vec<String>) -> Result<()> {
    let config = Config::from_env()?;
    let (label, base) = match take(&mut args, "--ci-group")?.as_deref() {
        Some("selected") => ("iets-selected", config.eval_memory_mib),
        Some("base") => ("iets-base", config.base_memory_mib),
        Some("full") | None => ("iets", config.eval_memory_mib),
        _ => bail!("invalid evaluation group"),
    };
    let ceiling = take(&mut args, "--workers")?
        .map(|s| s.parse::<usize>())
        .transpose()?
        .unwrap_or(config.workers)
        .min(config.workers);
    take(&mut args, "--max-memory-size")?;
    ensure!(base > 0 && ceiling > 0, "invalid evaluator budget");
    let request = Request::Evaluate {
        ceiling,
        base: base
            .checked_mul(MIB)
            .context("oversized evaluator budget")?,
    };
    let (grant, lease) = capacity::acquire(label, request)?;
    let store = env::var("NIX_DAEMON_SOCKET_PATH")
        .map_or_else(|_| "daemon".to_owned(), |s| format!("unix://{s}"));
    lease.inherit()?;
    Err(Command::new("iets")
        .args([
            "eval-jobs",
            "--no-ir-cache",
            "--eval-store",
            &store,
            "--max-memory-size",
            "0",
            "--workers",
            &grant.count.to_string(),
        ])
        .args(args)
        .exec()
        .into())
}

fn fast_build(args: &[OsString]) -> Result<()> {
    let bin =
        env::var_os("DISTRIBUTED_NIX_REAL_FAST_BUILD").context("missing ARC nix-fast-build")?;
    let mut cmd = Command::new(bin);
    if !supplied(args, "--remote") {
        if env::var_os("NIX_FAST_BUILD_NIX").is_none() {
            cmd.env("NIX_FAST_BUILD_NIX", executable("ci-nix")?);
        }
        if env::var_os("NIX_FAST_BUILD_EVAL_JOBS").is_none()
            && !supplied(args, "--eval-max-memory-size")
        {
            cmd.env("NIX_FAST_BUILD_EVAL_JOBS", executable("ci-iets")?);
        }
        if !job_limit(args) {
            cmd.args([
                "--max-jobs",
                &std::thread::available_parallelism()?.to_string(),
            ]);
        }
    }
    Err(cmd.args(args).exec().into())
}

pub fn dispatch() -> Option<Result<()>> {
    let mut args = env::args_os();
    let exe = PathBuf::from(args.next()?);
    match exe.file_name()?.to_str()? {
        "nix" => {
            return Some(if env::var_os("DISTRIBUTED_NIX_REAL_NIX").is_some() {
                nix_command(&args.collect::<Vec<_>>(), false)
            } else {
                Err(anyhow::anyhow!("missing ARC nix"))
            });
        }
        "nix-fast-build" => return Some(fast_build(&args.collect::<Vec<_>>())),
        _ => {}
    }
    let op = args.next()?;
    match op.to_str()? {
        "develop" => Some(develop(&args.collect::<Vec<_>>())),
        "ci-nix" => Some(nix_command(&args.collect::<Vec<_>>(), true)),
        "ci" | "ci-iets" | "ci-eval" => Some((|| {
            let args = args
                .map(|s| {
                    s.into_string()
                        .map_err(|_| anyhow::anyhow!("non-UTF8 CI argument"))
                })
                .collect::<Result<Vec<_>>>()?;
            match op.to_str() {
                Some("ci") => ci(args),
                Some("ci-iets") => iets(args),
                Some("ci-eval") => plan::run(args),
                _ => bail!("invalid CI command"),
            }
        })()),
        _ => None,
    }
}
