use anyhow::{Result, ensure};
use distributed_nix::{
    admissions::Admissions,
    linux, native,
    node::{Kind, Node},
    online,
    util::{Lock, durable, output},
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs,
    os::unix::{
        fs::{MetadataExt, symlink},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::Command,
};

fn node(directory: &Path) -> Node {
    Node {
        base: directory.join("state"),
        root: directory.join("worker"),
        origin: directory.join("origin"),
        lower: directory.join("origin"),
    }
}

fn fixture(directory: &Path) -> Result<(Node, Vec<String>, PathBuf)> {
    let node = node(directory);
    fs::create_dir_all(node.root.join("nix/store"))?;
    let mut paths = Vec::new();
    for name in ["directory", "large-file"] {
        let input = directory.join(name);
        if name == "directory" {
            fs::create_dir(&input)?;
            fs::write(input.join("payload"), vec![b'x'; 262144])?;
        } else {
            fs::write(&input, vec![b'y'; 262144])?;
        }
        let added = output(
            Command::new("nix-store")
                .args(["--option", "build-users-group", "", "--store"])
                .arg(&node.origin)
                .arg("--add")
                .arg(input),
        )?;
        paths.push(String::from_utf8(added.stdout)?.trim().to_owned());
    }
    native::copy(&node.origin, node.root.to_str().unwrap(), &paths)?;
    let manifest = native::dump(&node.origin, &paths)?;
    let file = directory.join("manifest.json");
    durable(&file, &manifest)?;
    durable(
        &node
            .origin
            .join(".distributed-nix-publications")
            .join(format!("{}.json", manifest.id()?)),
        &manifest,
    )?;
    node.admit(&file, false)?;
    // A second overlapping batch must be updated together with the first.
    let subset = native::dump(&node.origin, &paths[..1])?;
    durable(
        &node
            .origin
            .join(".distributed-nix-publications")
            .join(format!("{}.json", subset.id()?)),
        &subset,
    )?;
    let second = directory.join("subset.json");
    durable(&second, &subset)?;
    node.admit(&second, false)?;
    durable(&node.base.join("ready"), &json!({"ready":true}))?;
    Ok((node, paths, file))
}

fn target(node: &Node, path: &str) -> PathBuf {
    node.root.join(path.trim_start_matches('/'))
}

#[test]
fn live_admission_releases_export_gate_for_busy_outputs() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let worker = node(temp.path());
    let file = temp.path().join("manifest.json");
    let first = "/nix/store/00000000000000000000000000000000-a";
    let busy = "/nix/store/00000000000000000000000000000000-b";
    let info = json!({
        "narHash":"sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "narSize":120,
        "references":[],
    });
    durable(
        &file,
        &json!({
            "version":1,
            "roots":[first, busy],
            "paths":{first:info, busy:info},
        }),
    )?;
    let locked = target(&worker, &format!("{busy}.lock"));
    let held = Lock::acquire(&locked, false)?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| -> Result<()> {
        s.spawn(|| tx.send(worker.admit(&file, false)).unwrap());
        let result = rx.recv_timeout(std::time::Duration::from_secs(3));
        drop(held);
        ensure!(result?.unwrap_err().to_string().contains("Nix output busy"));
        Ok(())
    })?;
    for path in ["online-roots.lock", "admit.lock"] {
        ensure!(Lock::try_exclusive(&worker.base.join(path))?.is_some());
    }
    for path in [first, busy] {
        ensure!(Lock::try_exclusive(&target(&worker, &format!("{path}.lock")))?.is_some());
    }
    Ok(())
}

fn verify(node: &Node, paths: &[String]) -> Result<()> {
    for path in paths {
        let to = target(node, path);
        let from = node.lower.join(path.trim_start_matches('/'));
        ensure!(linux::mountpoint(&to)?);
        let a = to.metadata()?;
        let b = from.metadata()?;
        ensure!((a.dev(), a.ino()) == (b.dev(), b.ino()));
        let writable = if a.is_dir() {
            to.join("payload")
        } else {
            to.clone()
        };
        ensure!(fs::write(writable, "must not write").is_err());
        output(
            Command::new("nix-store")
                .args(["--option", "build-users-group", "", "--store"])
                .arg(&node.root)
                .arg("--verify-path")
                .arg(path),
        )?;
    }
    let db = Admissions::open(&node.base.join("admissions"))?;
    ensure!(db.relocations()?.is_empty());
    for id in db.ids()? {
        let journal = db.get(&id)?.unwrap();
        for (path, kind) in journal.plan {
            ensure!(
                kind == if path.ends_with("-directory") {
                    Kind::MountDir
                } else {
                    Kind::MountFile
                }
            );
        }
    }
    Ok(())
}

#[test]
fn relocation_child() -> Result<()> {
    if let Some(directory) = std::env::var_os("RELOCATION_CHILD") {
        node(Path::new(&directory)).relocate(&[], &BTreeSet::new())?;
    }
    Ok(())
}

#[test]
#[ignore = "requires mount privileges; runs in a private mount namespace"]
fn mounted_relocation_reclaims_payloads_and_recovers_crashes() -> Result<()> {
    if std::env::var_os("RELOCATION_NAMESPACE").is_none() {
        let status = Command::new("unshare")
            .args(["--mount", "--propagation", "private", "--"])
            .arg(std::env::current_exe()?)
            .args([
                "--exact",
                "mounted_relocation_reclaims_payloads_and_recovers_crashes",
                "--ignored",
                "--nocapture",
            ])
            .env("RELOCATION_NAMESPACE", "1")
            .status()?;
        ensure!(status.success());
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let (node, paths, _) = fixture(temp.path())?;
    ensure!(node.dispatch(&["resume-relocation".to_owned()])?["resumed"] == true);
    let metadata = native::dump(&node.root, &paths)?;
    durable(&node.base.join("online-gc.json"), &json!({"id":"pending"}))?;
    ensure!(node.relocate(&[], &BTreeSet::new())?["deferred"] == "online GC active");
    fs::remove_file(node.base.join("online-gc.json"))?;
    let source = node.lower.join(paths[0].trim_start_matches('/'));
    let unavailable = source.with_extension("unavailable");
    fs::rename(&source, &unavailable)?;
    ensure!(node.relocate(&[], &BTreeSet::new()).is_err());
    ensure!(node.base.join("ready").exists());
    ensure!(target(&node, &paths[0]).join("payload").metadata()?.len() == 262144);
    fs::rename(&unavailable, &source)?;
    let gate = Lock::acquire(&node.base.join("maintenance.lock"), true)?;
    ensure!(node.relocate(&[], &BTreeSet::new())?["deferred"].is_string());
    drop(gate);
    let group = online::group(&node.base, &node.root, Some("arc-live"))?;
    let roots = node
        .root
        .join("nix/var/nix/gcroots/distributed-nix-clients/pod-arc-live");
    symlink(&paths[1], roots.join("active"))?;
    symlink(
        "/nix/store/00000000000000000000000000000000-not-built",
        roots.join("negative-lookup"),
    )?;
    ensure!(node.relocate(&paths[..1], &BTreeSet::new())?["relocated"] == 0);
    ensure!(!linux::mountpoint(&target(&node, &paths[1]))?);
    drop(group);
    ensure!(node.relocate(&paths[..1], &BTreeSet::new())?["relocated"] == 1);
    ensure!(!linux::mountpoint(&target(&node, &paths[0]))?);
    ensure!(node.relocate(&[], &BTreeSet::new())?["relocated"] == 1);
    verify(&node, &paths)?;
    for (index, path) in paths.iter().enumerate() {
        let alias = temp.path().join(format!("mount-alias-{index}"));
        symlink(target(&node, path), &alias)?;
        ensure!(!linux::mountpoint(&alias)?, "a symlink is not a mount");
        fs::remove_file(&alias)?;
        ensure!(linux::mountpoint(&target(&node, path))?);
    }
    let parent_alias = temp.path().join("worker-alias");
    symlink(&node.root, &parent_alias)?;
    ensure!(linux::mountpoint(
        &parent_alias.join(paths[0].trim_start_matches('/'))
    )?);
    let dangling = temp.path().join("dangling");
    symlink(temp.path().join("missing"), &dangling)?;
    ensure!(!linux::mountpoint(&dangling)?);
    ensure!(native::dump(&node.root, &paths)?.paths == metadata.paths);
    for path in &paths {
        let to = target(&node, path);
        linux::unmount(&to)?;
        if to.is_dir() {
            ensure!(fs::read_dir(&to)?.next().is_none());
        } else {
            ensure!(to.metadata()?.len() == 0);
        }
    }
    ensure!(node.restore_admissions()?["replayed_batches"] == 0);
    verify(&node, &paths)?;
    for path in &paths {
        linux::unmount(&target(&node, path))?;
    }

    for point in [
        "relocation-after-intent",
        "relocation-after-delete",
        "relocation-after-mount",
        "relocation-before-database-commit",
        "relocation-after-database-commit",
    ] {
        let temp = tempfile::tempdir()?;
        let (node, paths, _) = fixture(temp.path())?;
        let status = Command::new(std::env::current_exe()?)
            .args(["--exact", "relocation_child", "--nocapture"])
            .env("RELOCATION_CHILD", temp.path())
            .env("DISTRIBUTED_NIX_FAILPOINT", point)
            .status()?;
        ensure!(
            status.signal() == Some(9),
            "failpoint not reached: {point}: {status}"
        );
        ensure!(!node.base.join("ready").exists());
        // Mounts disappear across pod replacement, while the local PVC survives.
        for path in &paths {
            let to = target(&node, path);
            if linux::mountpoint(&to)? {
                linux::unmount(&to)?;
            }
        }
        node.resume_relocation()?;
        node.resume_relocation()?;
        ensure!(!node.base.join("relocation.json").exists());
        verify(&node, &paths)?;
        for path in &paths {
            linux::unmount(&target(&node, path))?;
        }
    }

    // Nondeterministic input-addressed outputs must never switch to different bytes.
    let temp = tempfile::tempdir()?;
    let (node, paths, _) = fixture(temp.path())?;
    let variant = "/nix/store/00000000000000000000000000000000-variant".to_owned();
    for (root, payload) in [(&node.origin, &paths[0]), (&node.root, &paths[1])] {
        let mut info =
            native::dump(&node.origin, std::slice::from_ref(payload))?.paths[payload].clone();
        info["ca"] = serde_json::Value::Null;
        let destination = root.join(variant.trim_start_matches('/'));
        let source = node.origin.join(payload.trim_start_matches('/'));
        if source.is_dir() {
            fs::create_dir(&destination)?;
            fs::copy(source.join("payload"), destination.join("payload"))?;
        } else {
            fs::copy(source, destination)?;
        }
        let manifest = distributed_nix::manifest::Manifest::parse(
            json!({"version":1,"roots":[variant],"paths":{&variant:info}}),
        )?;
        native::register(root, &manifest)?;
    }
    let shared = native::dump(&node.origin, std::slice::from_ref(&variant))?;
    let local = native::dump(&node.root, std::slice::from_ref(&variant))?;
    let file = temp.path().join("variant.json");
    durable(&file, &shared)?;
    durable(
        &node
            .origin
            .join(".distributed-nix-publications")
            .join(format!("{}.json", shared.id()?)),
        &shared,
    )?;
    ensure!(node.admit(&file, false)?["local_variants"] == json!([variant]));
    ensure!(
        !Admissions::open(&node.base.join("admissions"))?
            .relocations()?
            .contains_key(&variant)
    );
    node.relocate(&[], &BTreeSet::new())?;
    ensure!(native::dump(&node.root, std::slice::from_ref(&variant))?.paths == local.paths);
    ensure!(!linux::mountpoint(&target(&node, &variant))?);
    ensure!(target(&node, &variant).metadata()?.len() == 262144);
    for path in &paths {
        linux::unmount(&target(&node, path))?;
    }
    Ok(())
}

#[test]
fn busy_relocation_releases_maintenance_for_native_clients() -> Result<()> {
    for name in ["online-operation.lock", "online-roots.lock", "admit.lock"] {
        let temp = tempfile::tempdir()?;
        let worker = node(temp.path());
        let busy = Lock::acquire(&worker.base.join(name), true)?;
        durable(&worker.base.join("ready"), &json!({"ready":true}))?;
        let (tx, rx) = std::sync::mpsc::channel();
        let other = node(temp.path());
        let task = std::thread::spawn(move || {
            let _ = tx.send(other.relocate(&[], &BTreeSet::new()));
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(busy);
        task.join().unwrap();
        ensure!(result??["deferred"].is_string(), "{name}");
        for lock in [
            "maintenance.lock",
            "online-operation.lock",
            "online-roots.lock",
            "admit.lock",
        ] {
            ensure!(
                Lock::try_exclusive(&worker.base.join(lock))?.is_some(),
                "{name}: {lock}"
            );
        }
        ensure!(worker.relocate(&[], &BTreeSet::new())?["relocated"] == 0);
    }
    Ok(())
}
