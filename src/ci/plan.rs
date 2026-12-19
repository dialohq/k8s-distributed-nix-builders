use super::{BASE, Config, PLAN, capacity, nix, report, take};
use crate::manifest::valid_path;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{cell::RefCell, collections::BTreeMap, env, fs, io::Write, path::Path, process::Stdio};

use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

type Jobs = BTreeMap<String, String>;

pub(super) fn valid_name(name: &str) -> bool {
    name.as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn check(name: &str, drv: &str) -> Result<()> {
    ensure!(
        valid_name(name) && valid_path(drv) && drv.ends_with(".drv"),
        "invalid check: {name}"
    );
    Ok(())
}

fn system(flake: &str, immutable: bool) -> Result<&str> {
    let (source, system) = flake
        .rsplit_once("#checks.")
        .context("expected a #checks.SYSTEM fragment")?;
    ensure!(valid_name(system), "invalid check system");
    ensure!(
        !immutable || source.strip_prefix("path:").is_some_and(valid_path),
        "cached plans require an immutable path:/nix/store source"
    );
    Ok(system)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    flake: String,
    base: Option<String>,
    jobs: Jobs,
    checksum: String,
}

impl Plan {
    fn digest(&self, config: &Config) -> Result<String> {
        let data = serde_json::to_vec(&(config, &self.flake, &self.base, &self.jobs))?;
        Ok(format!("{:x}", Sha256::digest(data)))
    }

    fn validate(&self, config: &Config) -> Result<()> {
        ensure!(!self.jobs.is_empty(), "no checks evaluated");
        for name in config.required_checks.iter().chain(&config.selected_checks) {
            ensure!(self.jobs.contains_key(name), "missing check: {name}");
        }
        Ok(())
    }

    fn reusable(mut self, new: &Plan, config: &Config) -> Result<Jobs> {
        ensure!(
            self.checksum == self.digest(config)?,
            "plan checksum or configuration changed"
        );
        ensure!(
            self.base == new.base && (self.base.is_some() || self.flake == new.flake),
            "source changed"
        );
        self.validate(config)?;
        for (attr, drv) in &self.jobs {
            check(attr, drv)?;
        }
        if self.flake != new.flake {
            self.jobs
                .retain(|name, _| !config.selected_checks.contains(name));
        }
        Ok(self.jobs)
    }

    fn load(&mut self, file: &Path, config: &Config, roots: &Path) -> Result<bool> {
        let old: Plan = serde_json::from_slice(&fs::read(file)?)?;
        let mut paths = old.reusable(self, config)?;
        if paths.is_empty() {
            return Ok(false);
        }
        let mut complete = true;
        if !root(roots, &paths)? {
            let count = paths.len();
            paths.retain(|name, drv| {
                let present = Path::new(drv).is_file();
                if !present && !config.selected_checks.contains(name) {
                    complete = false;
                }
                present
            });
            ensure!(
                !paths.is_empty() && paths.len() < count && root(roots, &paths)?,
                "cached derivations unavailable"
            );
        }
        report(format_args!(
            "Reusing {} checks from {}",
            paths.len(),
            self.base.as_ref().unwrap_or(&self.flake)
        ));
        self.jobs = paths;
        Ok(complete)
    }

    fn save(&mut self, file: &Path, config: &Config) -> Result<()> {
        self.checksum = self.digest(config)?;
        let mut tmp =
            tempfile::NamedTempFile::new_in(file.parent().context("missing plan directory")?)?;
        serde_json::to_writer(&mut tmp, self)?;
        tmp.persist(file)?;
        Ok(())
    }
}

fn root(roots: &Path, jobs: &Jobs) -> Result<bool> {
    fs::create_dir_all(roots)?;
    Ok(nix()
        .args([
            "build",
            "--no-substitute",
            "--max-jobs",
            "0",
            "--builders",
            "",
            "--out-link",
        ])
        .arg(roots.join("check"))
        .args(jobs.values())
        .stderr(Stdio::null())
        .status()?
        .success())
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Check {
    attr: String,
    system: String,
    drv_path: String,
}

fn emit(attr: &str, drv: &str, system: &str) -> Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{}",
        serde_json::json!({"attr":attr,"drvPath":drv,"system":system})
    )?;
    Ok(())
}

struct Evaluation<'a> {
    group: &'static str,
    flake: &'a str,
    selector: String,
}

struct Stream<'a> {
    args: &'a [String],
    roots: &'a Path,
    jobs: RefCell<&'a mut Jobs>,
}

impl Stream<'_> {
    async fn evaluate(&self, task: &Evaluation<'_>, workers: usize) -> Result<()> {
        let roots = self.roots.join(task.group);
        fs::create_dir_all(&roots)?;
        let mut cmd = Command::new(env::current_exe()?);
        cmd.args([
            "ci-iets",
            "--ci-group",
            task.group,
            "--workers",
            &workers.to_string(),
            "--gc-roots-dir",
        ])
        .arg(roots)
        .args(self.args)
        .args(["--select", &task.selector, "--flake", task.flake])
        .stdout(Stdio::piped())
        .kill_on_drop(true);
        let parent = std::process::id();
        // nix-fast-build may cancel its evaluation subprocess while output is streaming.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() as u32 != parent {
                    libc::_exit(1);
                }
                Ok(())
            });
        }
        let mut child = cmd.spawn()?;
        let expected = system(task.flake, false)?;
        let mut lines =
            BufReader::new(child.stdout.take().context("missing evaluator pipe")?).lines();
        while let Some(line) = lines.next_line().await? {
            let value: serde_json::Value = serde_json::from_str(&line)?;
            ensure!(value["error"].is_null(), "evaluation failed: {line}");
            let row: Check = serde_json::from_value(value)?;
            check(&row.attr, &row.drv_path)?;
            ensure!(
                row.system == expected && !self.jobs.borrow().contains_key(&row.attr),
                "unexpected check: {}",
                row.attr
            );
            writeln!(std::io::stdout().lock(), "{line}")?;
            self.jobs.borrow_mut().insert(row.attr, row.drv_path);
        }
        let status = child.wait().await?;
        ensure!(status.success(), "iets failed with {status}");
        Ok(())
    }

    async fn run(&self, tasks: &[Evaluation<'_>], workers: usize, config: &Config) -> Result<()> {
        if let [selected, base] = tasks {
            if let Some((a, b)) = capacity::eval_split(workers, config)? {
                tokio::try_join!(self.evaluate(selected, a), self.evaluate(base, b))?;
                return Ok(());
            }
        }
        for task in tasks {
            self.evaluate(task, workers).await?;
        }
        Ok(())
    }
}

fn names<'a>(keys: impl Iterator<Item = &'a String>) -> String {
    keys.map(|s| format!("\"{s}\""))
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn run(mut args: Vec<String>) -> Result<()> {
    let config = Config::from_env()?;
    let flake = take(&mut args, "--flake")?.context("missing flake")?;
    let roots = take(&mut args, "--gc-roots-dir")?.context("missing GC roots")?;
    let roots = Path::new(&roots);
    let workers = take(&mut args, "--workers")?
        .map(|n| n.parse::<usize>())
        .transpose()?
        .unwrap_or(config.workers)
        .min(config.workers);
    ensure!(workers > 0, "invalid evaluator worker count");
    let base = env::var(BASE).ok();
    ensure!(
        base.is_some() != config.selected_checks.is_empty(),
        "incomplete source partition"
    );
    let file = env::var_os(PLAN).map(std::path::PathBuf::from);
    let system_name = system(&flake, file.is_some())?.to_owned();
    if let Some(base) = &base {
        ensure!(
            system(base, file.is_some())? == system_name,
            "different check systems"
        );
    }
    let mut plan = Plan {
        flake,
        base,
        jobs: Jobs::new(),
        checksum: String::new(),
    };
    let complete = match &file {
        Some(file) if file.is_file() => plan.load(file, &config, roots).unwrap_or_else(|e| {
            eprintln!("Evaluation cache miss: {e}");
            false
        }),
        _ => false,
    };
    for (attr, drv) in &plan.jobs {
        emit(attr, drv, &system_name)?;
    }
    let mut tasks = Vec::new();
    let selected = names(
        config
            .selected_checks
            .iter()
            .filter(|n| !plan.jobs.contains_key(*n)),
    );
    if !selected.is_empty() {
        tasks.push(Evaluation {
            group: "selected",
            flake: &plan.flake,
            selector: format!("root: {{ inherit (root) {selected}; }}"),
        });
    }
    if !complete {
        let skip = names(
            plan.jobs.keys().chain(
                config
                    .selected_checks
                    .iter()
                    .filter(|n| !plan.jobs.contains_key(*n)),
            ),
        );
        tasks.push(Evaluation {
            group: if plan.base.is_some() { "base" } else { "full" },
            flake: plan.base.as_ref().unwrap_or(&plan.flake),
            selector: format!("root: builtins.removeAttrs root [ {skip} ]"),
        });
    }
    if !tasks.is_empty() {
        let stream = Stream {
            args: &args,
            roots,
            jobs: RefCell::new(&mut plan.jobs),
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(stream.run(&tasks, workers, &config))?;
    }
    plan.validate(&config)?;
    if let Some(file) = file {
        if let Err(e) = plan.save(&file, &config) {
            eprintln!("Cannot save CI plan: {e}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    const SOURCE: &str =
        "path:/nix/store/00000000000000000000000000000000-source#checks.x86_64-linux";
    const DRV: &str = "/nix/store/11111111111111111111111111111111-test.drv";

    #[test]
    fn rejects_mutable_plans_and_invalid_checks() {
        for name in ["../bad", "bad space", "-option", "x;", ""] {
            assert!(check(name, DRV).is_err());
        }
        for path in ["/tmp/foo.drv", "/nix/store/1-x.drv", "--help"] {
            assert!(check("ok", path).is_err());
        }
        assert!(system(".#checks.x86_64-linux", true).is_err());
        assert_eq!(system(SOURCE, true).unwrap(), "x86_64-linux");
    }
    #[test]
    fn validates_all_rows_before_reuse() -> Result<()> {
        let config = Config {
            selected_checks: BTreeSet::from(["app".into()]),
            required_checks: BTreeSet::from(["extra".into()]),
            ..Config::default()
        };
        let old = || -> Result<Plan> {
            let mut p = Plan {
                flake: SOURCE.into(),
                base: Some(SOURCE.into()),
                checksum: String::new(),
                jobs: Jobs::from([
                    ("app".into(), DRV.into()),
                    ("extra".into(), DRV.into()),
                    ("other".into(), DRV.into()),
                ]),
            };
            p.checksum = p.digest(&config)?;
            Ok(p)
        };
        let mut new = old()?;
        assert_eq!(old()?.reusable(&new, &config)?.len(), 3);
        new.flake = SOURCE.replace("source", "new");
        let filtered = old()?.reusable(&new, &config)?;
        assert_eq!(filtered.len(), 2);
        assert!(!filtered.contains_key("app"));
        let mut corrupt = old()?;
        corrupt.jobs.remove("other");
        assert!(corrupt.reusable(&new, &config).is_err());
        new.base = None;
        assert!(old()?.reusable(&new, &config).is_err());
        new.jobs.remove("extra");
        assert!(new.validate(&config).is_err());
        Ok(())
    }
}
