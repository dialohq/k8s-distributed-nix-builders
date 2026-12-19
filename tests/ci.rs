use anyhow::Result;
use std::{fs, os::unix::fs::symlink, path::Path, process::Command};

const PROGRAM: &str = env!("CARGO_BIN_EXE_distributed-nix");

fn alias(dir: &Path, name: &str) -> Result<Command> {
    let path = dir.join(name);
    symlink(PROGRAM, &path)?;
    let mut cmd = Command::new(&path);
    cmd.env("DISTRIBUTED_NIX_REAL_NIX", "echo")
        .env("DISTRIBUTED_NIX_REAL_FAST_BUILD", "echo")
        .env("DISTRIBUTED_NIX_CAPACITY_DIR", &path);
    Ok(cmd)
}

#[test]
fn explicit_limits_and_non_build_commands_pass_through() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let cmd = alias(temp.path(), "nix")?;
    for args in [
        "config show --json",
        "store add-path build",
        "build --help",
        "build --dry-run",
        "build -j0 foo",
        "build --cores=4 foo",
        "build --max-jobs 3",
        "build --option max-jobs 0",
        "eval --option cores 2",
        "run --cores 2 example -- build",
    ] {
        let out = Command::new(cmd.get_program())
            .envs(cmd.get_envs().map(|(k, v)| (k, v.unwrap())))
            .args(args.split_whitespace())
            .output()?;
        assert!(out.status.success(), "{args}: {:?}", out.stderr);
        assert_eq!(String::from_utf8(out.stdout)?.trim(), args);
    }
    Ok(())
}

#[test]
fn local_hit_makes_links_without_waiting_for_capacity() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let out = Command::new(PROGRAM)
        .env("DISTRIBUTED_NIX_REAL_NIX", "echo")
        .env("DISTRIBUTED_NIX_CAPACITY_DIR", temp.path().join("unused"))
        .args([
            "ci-nix",
            "--experimental-features",
            "nix-command flakes",
            "build",
            "check.drv^*",
            "--out-link",
            "result-foo",
        ])
        .output()?;
    assert!(out.status.success());
    let args = String::from_utf8(out.stdout)?;
    assert!(args.contains("--max-jobs 0 --no-substitute --builders "));
    assert!(args.contains("--out-link result-foo"));
    assert!(String::from_utf8(out.stderr)?.contains("result-foo: local hit"));
    assert!(!temp.path().join("unused").exists());
    Ok(())
}

#[test]
fn remote_invocations_avoid_local_callbacks() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut cmd = alias(temp.path(), "nix-fast-build")?;
    let out = cmd
        .args(["--remote=test-host", "--flake", ".#checks"])
        .output()?;
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8(out.stdout)?.trim(),
        "--remote=test-host --flake .#checks"
    );
    Ok(())
}

#[test]
fn develop_requires_a_flake_and_a_command() -> Result<()> {
    let temp = tempfile::tempdir()?;
    for args in [
        "",
        ".#ci",
        ".#ci --command",
        "--help --command true",
        ".#ci --profile x",
    ] {
        let out = Command::new(PROGRAM)
            .env("DISTRIBUTED_NIX_CAPACITY_DIR", temp.path().join("unused"))
            .arg("develop")
            .args(args.split_whitespace())
            .output()?;
        assert!(!out.status.success());
        assert!(String::from_utf8(out.stderr)?.contains("develop FLAKE --command"));
    }
    assert!(!temp.path().join("unused").exists());
    Ok(())
}

#[test]
fn invalid_check_selection_never_starts_evaluation() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = temp.path().join("config");
    for config in [
        r#"{"workers":0}"#,
        r#"{"selectedChecks":["bad/attr"]}"#,
        r#"{"selectedChecks":["foo"]}"#,
        r#"{"unknown":1}"#,
    ] {
        fs::write(&file, config)?;
        let out = Command::new(PROGRAM)
            .env("PATH", temp.path())
            .args(["ci", "--flake", ".#checks.x86_64-linux", "--config"])
            .arg(&file)
            .output()?;
        assert!(!out.status.success());
        assert!(!String::from_utf8(out.stderr)?.contains("No such file"));
    }
    Ok(())
}
