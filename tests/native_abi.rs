//! Real native Nix stores, exercised directly through the linked C ABI.
use anyhow::{Result, ensure};
use distributed_nix::{native, util::output};
use serde_json::json;
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
};

fn seed(source: &Path) -> Result<Vec<String>> {
    fs::create_dir_all(source)?;
    let mut paths = Vec::new();
    for i in 0..2 {
        let input = source.with_file_name(format!("fixture-{i}"));
        fs::write(&input, format!("C ABI transaction fixture {i}\n"))?;
        let out = output(
            Command::new("nix-store")
                .args(["--option", "build-users-group", "", "--store"])
                .arg(source)
                .arg("--add")
                .arg(&input),
        )?;
        paths.push(String::from_utf8(out.stdout)?.trim().to_string());
    }
    Ok(paths)
}

#[cfg(target_os = "linux")]
#[test]
fn opening_a_native_store_preserves_the_existing_wal_reader() -> Result<()> {
    use std::os::fd::AsRawFd;

    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("store");
    let paths = seed(&root)?;
    let dir = root.join("nix/var/nix/db");
    let shm = fs::File::open(dir.join("db.sqlite-shm"))?;
    let db = rusqlite::Connection::open_with_flags(
        dir.join("db.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    db.execute_batch("BEGIN; SELECT count(*) FROM ValidPaths;")?;

    let has_lease = || -> Result<bool> {
        // SQLite holds a shared dead-man switch at byte 128. OFD queries see our own POSIX locks.
        let mut lock = libc::flock {
            l_type: libc::F_WRLCK as _,
            l_whence: libc::SEEK_SET as _,
            l_start: 128,
            l_len: 1,
            l_pid: 0,
        };
        if unsafe { libc::fcntl(shm.as_raw_fd(), libc::F_OFD_GETLK, &mut lock) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(i32::from(lock.l_type) == libc::F_RDLCK && lock.l_pid == std::process::id() as i32)
    };
    ensure!(has_lease()?, "missing SQLite WAL reader lock");
    native::dump(&root, &paths)?;
    ensure!(has_lease()?, "second store dropped the WAL reader lock");
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn independent_writers_publish_complete_realisations() -> Result<()> {
    const WORKER: &str = "TEST_REGISTER_STORE";
    if let Some(root) = std::env::var_os(WORKER) {
        let manifest = serde_json::from_reader(std::io::stdin().lock())?;
        native::register(Path::new(&root), &manifest)?;
        return Ok(());
    }

    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("store");
    let paths = seed(&root)?;
    let mut manifest = native::dump(&root, &paths)?;
    let id = |i| format!("sha256:{i:064x}!out");
    let mut deps = serde_json::Map::new();
    for i in 1..=32 {
        let path = paths[0].trim_start_matches("/nix/store/");
        deps.insert(id(i), json!(path));
        manifest.realisations.insert(
            id(i),
            json!({
                "id":id(i), "outPath":path, "signatures":[], "dependentRealisations":{}
            }),
        );
    }
    let parent = id(0);
    manifest.realisations.insert(
        parent.clone(),
        json!({
            "id":parent, "outPath":paths[1].trim_start_matches("/nix/store/"),
            "signatures":[], "dependentRealisations":deps
        }),
    );

    let signatures: Vec<_> = (0..6).map(|i| format!("cache-{i}:sig")).collect();
    let mut writers = Vec::new();
    for signature in &signatures {
        let mut writer = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "independent_writers_publish_complete_realisations",
                "--nocapture",
            ])
            .env(WORKER, &root)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()?;
        manifest.realisations.get_mut(&parent).unwrap()["signatures"] = json!([signature]);
        serde_json::to_writer(writer.stdin.as_mut().unwrap(), &manifest)?;
        writers.push(writer);
    }
    // Each reader waits for EOF before entering the native store.
    for writer in &mut writers {
        drop(writer.stdin.take());
    }
    let statuses = writers
        .iter_mut()
        .map(std::process::Child::wait)
        .collect::<std::io::Result<Vec<_>>>()?;
    ensure!(
        statuses.iter().all(|s| s.success()),
        "registration failed: {statuses:?}"
    );

    let db = rusqlite::Connection::open_with_flags(
        root.join("nix/var/nix/db/db.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let counts: (i64, i64) = db.query_row(
        "SELECT (SELECT count(*) FROM Realisations), (SELECT count(*) FROM RealisationsRefs)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    ensure!(
        counts == (33, 32),
        "unexpected realisations and dependencies: {counts:?}"
    );
    manifest.realisations.get_mut(&parent).unwrap()["signatures"] = json!(signatures);
    let result = native::dump_realisations(&root, &[manifest.realisations[&parent].clone()])?;
    ensure!(result["manifest"]["realisations"] == serde_json::to_value(manifest.realisations)?);
    Ok(())
}

#[test]
fn native_transaction_roundtrip_conflict_and_concurrent_calls() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("source-store");
    let target = tmp.path().join("target-store");
    fs::create_dir_all(&target)?;
    let paths = seed(&source)?;
    let manifest = native::dump(&source, &paths)?;
    ensure!(
        manifest.paths.len() == 2,
        "expected two real native records"
    );
    let preflight = native::check(&target, &manifest)?;
    ensure!(
        preflight["existing"] == json!([]),
        "unexpected existing paths"
    );
    // The controller establishes filesystem contents before metadata admission.
    for p in manifest.paths.keys() {
        let relative = p.trim_start_matches('/');
        let dest = target.join(relative);
        fs::create_dir_all(dest.parent().unwrap())?;
        fs::copy(source.join(relative), dest)?;
    }
    let registered = native::register(&target, &manifest)?;
    ensure!(
        registered["registered"] == true && registered["paths"] == 2 && registered["changed"] == 2,
        "registration failed"
    );
    let db = rusqlite::Connection::open(target.join("nix/var/nix/db/db.sqlite"))?;
    let version = || db.query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0));
    let before = version()?;
    let replay = native::register(&target, &manifest)?;
    ensure!(replay["changed"] == 0 && replay["paths"] == 2);
    ensure!(
        version()? == before,
        "identical admission rewrote the native store"
    );
    let ids = [
        format!("sha256:{}!out", "1".repeat(64)),
        format!("sha256:{}!out", "0".repeat(64)),
    ];
    let mut ca = manifest.clone();
    for (index, id) in ids.iter().enumerate() {
        ca.realisations.insert(id.clone(), json!({
            "id":id, "outPath":paths[index].trim_start_matches("/nix/store/"), "signatures":[],
            "dependentRealisations": if index == 0 { json!({}) } else { json!({&ids[0]: paths[0].trim_start_matches("/nix/store/")}) },
        }));
    }
    let edges = || {
        db.query_row("SELECT count(*) FROM RealisationsRefs", [], |row| {
            row.get::<_, i64>(0)
        })
    };
    let mut legacy = ca.clone();
    legacy.realisations.get_mut(&ids[1]).unwrap()["dependentRealisations"] = json!({});
    native::register(&target, &legacy)?;
    ensure!(edges()? == 0);
    ensure!(native::register(&target, &ca)?["changed"] == 0);
    ensure!(edges()? == 1, "missing dependency was not restored");
    let before = version()?;
    for _ in 0..3 {
        ensure!(native::register(&target, &ca)?["changed"] == 0);
    }
    ensure!(edges()? == 1, "replay duplicated a dependency");
    ensure!(version()? == before, "replay rewrote the native store");
    let dumped = native::dump_realisations(&target, &[ca.realisations[&ids[1]].clone()])?;
    let result = distributed_nix::manifest::Manifest::parse(dumped["manifest"].clone())?;
    ensure!(
        result.realisations == ca.realisations,
        "CA dependency closure was not preserved"
    );
    let mut conflict = ca.clone();
    conflict.realisations.get_mut(&ids[0]).unwrap()["outPath"] =
        json!(paths[1].trim_start_matches("/nix/store/"));
    conflict.realisations.get_mut(&ids[1]).unwrap()["dependentRealisations"] =
        json!({&ids[0]: paths[1].trim_start_matches("/nix/store/")});
    ensure!(
        native::register(&target, &conflict)
            .unwrap_err()
            .to_string()
            .contains("conflicting realisation"),
        "CA conflict was accepted"
    );
    let independent_id = format!("sha256:{}!out", "2".repeat(64));
    conflict.realisations.insert(
        independent_id.clone(),
        json!({
            "id": independent_id, "outPath": paths[1].trim_start_matches("/nix/store/"),
            "signatures": [], "dependentRealisations": {},
        }),
    );
    let detected: Vec<String> =
        serde_json::from_value(native::realisation_conflicts(&target, &conflict)?)?;
    ensure!(detected.contains(&ids[0]) && !detected.contains(&independent_id));
    let blocked = conflict.blocked_realisations([ids[0].clone()].into_iter().collect())?;
    ensure!(
        blocked.contains(&ids[1]) && !blocked.contains(&independent_id),
        "conflict dependency propagation failed"
    );
    ensure!(
        native::realisation_conflicts(&target, &ca)? == json!([]),
        "compatible mappings rejected"
    );
    let independent = conflict.realisation_closure(&[independent_id.clone()])?;
    ensure!(independent.paths.len() == 1 && independent.realisations.len() == 1);
    native::register(&target, &independent)?;
    let blocked = conflict.realisation_closure(&[ids[1].clone()])?;
    ensure!(blocked.realisations.len() == 2, "dependency was dropped");
    ensure!(
        native::register(&target, &blocked).is_err(),
        "dependent conflict was hidden"
    );
    let kept = native::dump_realisations(&target, &[ca.realisations[&ids[1]].clone()])?;
    ensure!(
        kept["manifest"]["realisations"] == serde_json::to_value(&ca.realisations)?,
        "existing mappings changed"
    );
    ensure!(conflict.realisation_closure(&["missing".into()]).is_err());
    let mut missing = ca.clone();
    missing.realisations.remove(&ids[0]);
    ensure!(
        native::register(&target, &missing).is_err(),
        "incomplete CA closure was accepted"
    );
    for signature in ["cache-a:one", "cache-b:two"] {
        let mut signed = ca.clone();
        signed.realisations.get_mut(&ids[1]).unwrap()["signatures"] = json!([signature]);
        native::register(&target, &signed)?;
    }
    native::register(&target, &legacy)?;
    let signed = native::dump_realisations(&target, &[ca.realisations[&ids[1]].clone()])?;
    let record = &signed["manifest"]["realisations"][&ids[1]];
    ensure!(record["signatures"] == json!(["cache-a:one", "cache-b:two"]));
    ensure!(record["dependentRealisations"] == ca.realisations[&ids[1]]["dependentRealisations"]);
    ensure!(edges()? == 1, "signature update duplicated a dependency");
    drop(db);
    let roundtrip = native::dump(&target, &paths)?;
    for (p, info) in &manifest.paths {
        for key in [
            "narHash",
            "narSize",
            "references",
            "ca",
            "deriver",
            "signatures",
        ] {
            ensure!(
                info.get(key) == roundtrip.paths[p].get(key),
                "metadata changed: {key}"
            );
        }
    }
    let mut conflict = manifest.clone();
    conflict.paths.get_mut(&paths[0]).unwrap()["narSize"] = json!(1);
    let err = native::register(&target, &conflict)
        .unwrap_err()
        .to_string();
    ensure!(
        err.contains("conflicting already-registered"),
        "native exception lost: {err}"
    );
    ensure!(
        native::admit_local(&target, &conflict, &paths, true).is_err(),
        "CA conflict bypassed by local ownership"
    );
    ensure!(
        native::canonical_manifest(&target, &conflict).is_err(),
        "CA conflict canonicalized"
    );

    let ia_origin = tmp.path().join("ia-origin");
    let ia_worker = tmp.path().join("ia-worker");
    let path = &paths[0];
    let mut canonical = manifest.clone();
    canonical.roots = vec![path.clone()];
    canonical.paths.get_mut(path).unwrap()["ca"] = serde_json::Value::Null;
    canonical.paths.get_mut(path).unwrap()["references"] = json!([&paths[1]]);
    let mut variant = canonical.clone();
    variant.paths.retain(|p, _| p == path);
    let mut alternate = manifest.paths[&paths[1]].clone();
    alternate["ca"] = serde_json::Value::Null;
    variant.paths.insert(path.clone(), alternate);
    for (root, contents, metadata) in [
        (&ia_origin, path, &canonical),
        (&ia_worker, &paths[1], &variant),
    ] {
        let destination = root.join(path.trim_start_matches('/'));
        fs::create_dir_all(destination.parent().unwrap())?;
        fs::copy(source.join(contents.trim_start_matches('/')), destination)?;
        fs::copy(
            source.join(paths[1].trim_start_matches('/')),
            root.join(paths[1].trim_start_matches('/')),
        )?;
        native::register(root, metadata)?;
    }
    ensure!(
        native::check(&ia_worker, &canonical).is_err(),
        "unowned conflict accepted"
    );
    let accepted = native::admit_local(&ia_worker, &canonical, &[path.clone()], true)?;
    ensure!(
        accepted["local_variants"] == json!([path]),
        "local variant not reported"
    );
    let kept = native::dump(&ia_worker, &[path.clone()])?;
    ensure!(
        kept.paths[path]["narHash"] == variant.paths[path]["narHash"],
        "local metadata overwritten"
    );
    let normalized = native::canonical_manifest(&ia_origin, &variant)?;
    ensure!(
        normalized.paths[path]["narHash"] == canonical.paths[path]["narHash"],
        "origin canonical output replaced"
    );
    ensure!(
        normalized.paths.contains_key(&paths[1]),
        "canonical dependency omitted from closure"
    );
    for root in [&ia_origin, &ia_worker] {
        output(
            Command::new("nix-store")
                .arg("--store")
                .arg(root)
                .args(["--verify", "--check-contents"]),
        )?;
    }
    // Concurrent Rust threads share the ABI's serialized Nix entrypoint. Every
    // call reopens the store, so stale negative lookup caches cannot survive.
    std::thread::scope(|s| -> Result<()> {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| -> Result<()> {
                    for _ in 0..8 {
                        let checked = native::check(&target, &manifest)?;
                        ensure!(
                            checked["existing"].as_array().unwrap().len() == 2,
                            "stale metadata"
                        );
                        ensure!(
                            native::dump(&target, &paths)?.paths == roundtrip.paths,
                            "transaction corrupted"
                        );
                    }
                    Ok(())
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap()?;
        }
        Ok(())
    })?;
    let mut signed = manifest.clone();
    signed.paths.get_mut(&paths[0]).unwrap()["signatures"] = json!(["test:signature"]);
    ensure!(native::register(&target, &signed)?["changed"] == 1);
    ensure!(native::register(&target, &manifest)?["changed"] == 0);
    let retained = native::dump(&target, &paths)?;
    ensure!(retained.paths[&paths[0]]["signatures"] == json!(["test:signature"]));
    let integrity = output(
        Command::new("nix-store")
            .args(["--store"])
            .arg(&target)
            .args(["--verify", "--check-contents"]),
    )?;
    ensure!(
        integrity.status.success(),
        "native contents verification failed"
    );

    let root = target.join("nix/var/nix/gcroots/test-keep");
    std::os::unix::fs::symlink(&paths[0], &root)?;
    let snapshot = native::gc_snapshot(&target)?;
    ensure!(
        snapshot["live"]
            .as_array()
            .unwrap()
            .contains(&json!(paths[0])),
        "native GC lost root"
    );
    let error = native::gc_delete(&target, &[paths[0].clone()].into_iter().collect()).unwrap_err();
    ensure!(
        error.to_string().contains("still alive"),
        "GC disabled native liveness checks"
    );
    let safety = target.join("nix/var/nix/gcroots/distributed-nix");
    fs::create_dir_all(&safety)?;
    std::os::unix::fs::symlink(&paths[1], safety.join("shared"))?;
    let online = native::online_snapshot(&target)?;
    ensure!(
        online["live"]
            .as_array()
            .unwrap()
            .contains(&json!(paths[0])),
        "online mark lost an ordinary root"
    );
    ensure!(
        !online["live"]
            .as_array()
            .unwrap()
            .contains(&json!(paths[1])),
        "synthetic sharing pin made dead paths immortal"
    );
    let ordinary = native::gc_snapshot(&target)?;
    ensure!(
        ordinary["live"]
            .as_array()
            .unwrap()
            .contains(&json!(paths[1]))
    );
    fs::remove_file(safety.join("shared"))?;
    fs::remove_file(root)?;
    let dead = paths.iter().cloned().collect();
    native::gc_delete(&target, &dead)?;
    native::gc_delete(&target, &dead)?; // Idempotent deletion after a lost acknowledgement.
    ensure!(
        native::check(&target, &manifest)?["existing"] == json!([]),
        "GC left metadata behind"
    );
    Ok(())
}

#[test]
fn online_mark_honors_both_retention_settings_for_ca_derivers() -> Result<()> {
    let Ok(policy) = std::env::var("TEST_GC_RETENTION") else {
        for policy in ["false false", "false true", "true false", "true true"] {
            let (derivations, outputs) = policy.split_once(' ').unwrap();
            output(Command::new(std::env::current_exe()?)
                .args(["--exact", "online_mark_honors_both_retention_settings_for_ca_derivers", "--nocapture"])
                .env("TEST_GC_RETENTION", policy)
                .env("NIX_CONFIG", format!("experimental-features = nix-command flakes ca-derivations\nkeep-derivations = {derivations}\nkeep-outputs = {outputs}\nbuild-users-group =")))?;
        }
        return Ok(());
    };
    let (derivations, outputs) = policy.split_once(' ').unwrap();
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("source");
    let target = tmp.path().join("target");
    let fixture = tmp.path().join("ca-output");
    fs::write(&fixture, "CA output with a recorded deriver\n")?;
    let out = String::from_utf8(
        output(
            Command::new("nix-store")
                .args(["--option", "build-users-group", "", "--store"])
                .arg(&source)
                .arg("--add")
                .arg(&fixture),
        )?
        .stdout,
    )?
    .trim()
    .to_owned();
    let drv = String::from_utf8(output(Command::new("nix-instantiate").args(["--option","build-users-group","","--store"]).arg(&source).args(["--expr",r#"builtins.derivation { name="ca-deriver"; system="x86_64-linux"; builder="/bin/sh"; __contentAddressed=true; outputHashAlgo="sha256"; outputHashMode="recursive"; }"#]))?.stdout)?.trim().to_owned();
    let mut manifest = native::dump(&source, &[out.clone(), drv.clone()])?;
    manifest.paths.get_mut(&out).unwrap()["deriver"] = json!(drv);
    for path in manifest.paths.keys() {
        let relative = path.trim_start_matches('/');
        let destination = target.join(relative);
        fs::create_dir_all(destination.parent().unwrap())?;
        fs::copy(source.join(relative), destination)?;
    }
    native::register(&target, &manifest)?;
    let static_derivers = output(Command::new("nix-store").arg("--store").arg(&target).args([
        "--query",
        "--valid-derivers",
        &out,
    ]))?;
    ensure!(
        static_derivers.stdout.is_empty(),
        "fixture unexpectedly has a static output record"
    );
    std::os::unix::fs::symlink(&out, target.join("nix/var/nix/gcroots/live-ca-output"))?;
    let snapshot: distributed_nix::gc::Snapshot =
        serde_json::from_value(native::online_snapshot(&target)?)?;
    ensure!(snapshot.graph[&out].contains(&drv) == (derivations == "true"));
    ensure!(snapshot.graph[&drv].contains(&out) == (outputs == "true"));
    ensure!(snapshot.metadata[&out].nar_size > 0);
    let plan = distributed_nix::gc::plan("00000000000000000000000000000001", &vec![snapshot; 4])?;
    ensure!(plan.keep.contains(&drv) == (derivations == "true"));
    fs::remove_file(target.join("nix/var/nix/gcroots/live-ca-output"))?;
    std::os::unix::fs::symlink(&drv, target.join("nix/var/nix/gcroots/live-derivation"))?;
    let snapshot = serde_json::from_value(native::online_snapshot(&target)?)?;
    let plan = distributed_nix::gc::plan("00000000000000000000000000000001", &vec![snapshot; 4])?;
    ensure!(plan.keep.contains(&out) == (outputs == "true"));
    Ok(())
}
