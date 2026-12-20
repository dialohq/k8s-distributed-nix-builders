//! Reclaim published local payloads only while native clients are fenced.
use crate::{
    admissions::Admissions,
    native,
    node::{Kind, Node, pathlocks, physical, present},
    util::*,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    os::unix::fs::MetadataExt,
    path::PathBuf,
    time::Duration,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    kinds: BTreeMap<String, Kind>,
}

#[derive(PartialEq, Eq, Debug)]
struct Protected {
    groups: BTreeMap<PathBuf, (u64, u64, i64, i64)>,
    pending: BTreeSet<String>,
}

impl Protected {
    fn snapshot(node: &Node, pending: &BTreeMap<String, Value>) -> Result<Self> {
        let mut groups = BTreeMap::new();
        for dir in node.client_root_directories()? {
            let m = dir.metadata()?;
            groups.insert(dir, (m.dev(), m.ino(), m.ctime(), m.ctime_nsec()));
        }
        Ok(Self {
            groups,
            pending: pending.keys().cloned().collect(),
        })
    }
}

impl Node {
    // Called before admitting clients after a crash, including before runtime seeding.
    pub fn resume_relocation(&self) -> Result<()> {
        let _gate = Lock::acquire(&self.base.join("maintenance.lock"), false)?;
        self.resume_relocation_locked()
    }

    pub(crate) fn resume_relocation_locked(&self) -> Result<()> {
        let _operation = Lock::acquire(&self.base.join("online-operation.lock"), false)?;
        let _admit = Lock::acquire(&self.base.join("admit.lock"), false)?;
        self.online_restore_checkpoint()?;
        if self.base.join("relocation.json").exists() {
            self.finish_relocation()?;
        }
        Ok(())
    }

    fn finish_relocation(&self) -> Result<usize> {
        let file = self.base.join("relocation.json");
        let intent: Intent = serde_json::from_value(read_json(&file)?)?;
        ensure!(!intent.kinds.is_empty(), "empty relocation intent");
        let _gc = Lock::acquire(&self.root.join("nix/var/nix/gc.lock"), true)?;
        let _paths = pathlocks(
            &self.root,
            intent.kinds.keys().cloned(),
            intent.kinds.len(),
            true,
        )?;
        refresh_metadata(&self.lower.join("nix/store"))?;
        for (path, kind) in &intent.kinds {
            ensure!(crate::manifest::valid_path(path), "invalid relocation path");
            ensure!(
                matches!(kind, Kind::MountDir | Kind::MountFile),
                "invalid relocation kind"
            );
            let source = physical(&self.lower, path);
            let target = physical(&self.root, path);
            refresh_metadata(&source)?;
            let metadata = source.symlink_metadata()?;
            ensure!(
                if *kind == Kind::MountDir {
                    metadata.is_dir()
                } else {
                    metadata.is_file()
                },
                "relocation source changed type"
            );
            if !crate::linux::mountpoint(&target)? {
                if present(&target) {
                    if target.symlink_metadata()?.is_dir() {
                        fs::remove_dir_all(&target)?;
                    } else {
                        fs::remove_file(&target)?;
                    }
                }
                syncdir(target.parent().unwrap())?;
                failpoint("relocation-after-delete");
                if *kind == Kind::MountDir {
                    fs::create_dir(&target)?;
                } else {
                    OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&target)?;
                }
                crate::linux::bind(&source, &target)?;
            }
            let mounted = target.metadata()?;
            ensure!(
                (metadata.dev(), metadata.ino()) == (mounted.dev(), mounted.ino()),
                "relocation mount provenance mismatch"
            );
            crate::linux::mount(
                None,
                &target,
                None,
                libc::MS_REMOUNT | libc::MS_BIND | libc::MS_RDONLY,
                None,
            )?;
            failpoint("relocation-after-mount");
        }
        syncdir(&self.root.join("nix/store"))?;
        Admissions::open(&self.base.join("admissions"))?.relocated(&intent.kinds)?;
        failpoint("relocation-after-database-commit");
        fs::remove_file(file)?;
        syncdir(&self.base)?;
        Ok(intent.kinds.len())
    }

    pub fn relocate(&self, seed: &[String], pods: &BTreeSet<String>) -> Result<Value> {
        self.relocate_pass(seed, pods, &mut None)
    }

    fn relocate_pass(
        &self,
        seed: &[String],
        pods: &BTreeSet<String>,
        retained: &mut Option<Protected>,
    ) -> Result<Value> {
        let Some(_gate) = Lock::try_exclusive(&self.base.join("maintenance.lock"))? else {
            return Ok(json!({"deferred":"native clients active"}));
        };
        let Some(_operation) = Lock::try_exclusive(&self.base.join("online-operation.lock"))?
        else {
            return Ok(json!({"deferred":"online operation active"}));
        };
        ensure!(
            self.base.join("ready").exists(),
            "store recovery incomplete"
        );
        ensure!(
            !self.base.join("relocation.json").exists(),
            "unfinished relocation requires recovery"
        );
        if self.base.join("online-gc.json").exists() {
            return Ok(json!({"deferred":"online GC active"}));
        }
        let Some(roots) = Lock::try_exclusive(&self.base.join("online-roots.lock"))? else {
            return Ok(json!({"deferred":"client roots active"}));
        };
        let Some(_admit) = Lock::try_exclusive(&self.base.join("admit.lock"))? else {
            return Ok(json!({"deferred":"store admission or transfer active"}));
        };
        self.prune_client_roots_locked(pods, &roots)?;
        let mut db = Admissions::open(&self.base.join("admissions"))?;
        let pending = db.relocations()?;
        if pending.is_empty() {
            *retained = None;
            return Ok(json!({"relocated":0}));
        }

        let snapshot = Protected::snapshot(self, &pending)?;
        // A retained set may only skip work. Every move requires a fresh native closure.
        if retained.as_ref() == Some(&snapshot) {
            return Ok(json!({"relocated":0,"retained":pending.len(),"unchanged":true}));
        }
        *retained = None;
        let mut live = self.client_roots()?;
        live.extend(seed.iter().cloned());
        let protected = native::valid_closure(&self.root, &live)?;
        let paths: Vec<_> = pending
            .keys()
            .filter(|p| !protected.contains(*p))
            .cloned()
            .collect();
        if paths.is_empty() {
            *retained = Some(snapshot);
            return Ok(json!({"relocated":0,"retained":pending.len()}));
        }
        let current = native::dump(&self.root, &paths)?;
        let mut kinds = BTreeMap::new();
        let mut retained = BTreeMap::new();
        let known = db.known(paths.iter())?;
        refresh_metadata(&self.lower.join("nix/store"))?;
        for path in &paths {
            ensure!(
                known.get(path) == Some(&Kind::Local),
                "relocation queue is not local: {path}"
            );
            let expected = &pending[path];
            let actual = &current.paths[path];
            // A nondeterministic input-addressed build can differ from the shared winner.
            if ["narHash", "narSize", "references", "ca"]
                .iter()
                .any(|k| actual[*k] != expected[*k])
            {
                retained.insert(path.clone(), Kind::Local);
                continue;
            }
            let source = physical(&self.lower, path);
            refresh_metadata(&source)?;
            let metadata = source.symlink_metadata()?;
            if metadata.is_dir() {
                kinds.insert(path.clone(), Kind::MountDir);
            } else if metadata.is_file() && metadata.len() > 65536 {
                kinds.insert(path.clone(), Kind::MountFile);
            } else {
                // Tiny standalone files and symlinks intentionally remain local.
                retained.insert(path.clone(), Kind::Local);
            }
        }
        if !retained.is_empty() {
            db.relocated(&retained)?;
        }
        if kinds.is_empty() {
            return Ok(json!({"relocated":0,"retained":pending.len()}));
        }
        let ready = read_json(&self.base.join("ready"))?;
        fs::remove_file(self.base.join("ready"))?;
        syncdir(&self.base)?;
        durable(&self.base.join("relocation.json"), &Intent { kinds })?;
        failpoint("relocation-after-intent");
        let count = self.finish_relocation()?;
        durable(&self.base.join("ready"), &ready)?;
        Ok(json!({"relocated":count}))
    }

    pub fn relocator(&self) -> Result<Value> {
        let seed: Vec<String> =
            serde_json::from_value(self.runtime()?["seed"].clone()).context("runtime seed")?;
        let pods = std::env::var("DISTRIBUTED_NIX_POD_UID")
            .ok()
            .into_iter()
            .collect();
        let mut retained = None;
        loop {
            let report = self.relocate_pass(&seed, &pods, &mut retained)?;
            durable(&self.base.join("relocator-status.json"), &report)?;
            std::thread::sleep(Duration::from_secs(5));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::unix::fs::symlink, path::Path, process::Command};

    #[test]
    fn only_unchanged_protected_sets_skip_the_native_walk() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let node = Node {
            base: tmp.path().join("base"),
            root: tmp.path().join("worker"),
            ..Default::default()
        };
        fs::create_dir(&node.base)?;
        durable(&node.base.join("ready"), &json!({}))?;
        let drv = capture(
            Command::new("nix-instantiate")
                .arg("--store")
                .arg(&node.root)
                .arg("--expr")
                .arg(
                    r#"derivation { name="pin"; system=builtins.currentSystem;
                 builder="/bin/sh"; src=builtins.toFile "input" "retain"; }"#,
                ),
        )?;
        let drv = drv.trim().to_owned();
        let closure = native::dump(&node.root, std::slice::from_ref(&drv))?;
        let group = crate::online::group(&node.base, &node.root, Some("live"))?;
        let dir = node.client_root_directories()?.pop_first().unwrap();
        symlink(&drv, dir.join(Path::new(&drv).file_name().unwrap()))?;
        let mut db = Admissions::open(&node.base.join("admissions"))?;
        let mut retained = None;
        let pods = BTreeSet::new();
        let pass = |last: &mut Option<Protected>| node.relocate_pass(&[], &pods, last);
        db.queue_relocations(&BTreeMap::from([(
            drv.clone(),
            closure.paths[&drv].clone(),
        )]))?;
        assert_eq!(pass(&mut retained)?["retained"], 1);
        assert_eq!(pass(&mut retained)?["unchanged"], true);
        db.queue_relocations(&closure.paths)?;
        assert_eq!(pass(&mut retained)?["retained"], 2);
        assert_eq!(pass(&mut retained)?["unchanged"], true);
        let another = crate::online::group(&node.base, &node.root, Some("new"))?;
        assert!(pass(&mut retained)?["unchanged"].is_null());
        assert_eq!(pass(&mut retained)?["unchanged"], true);
        drop(another);
        assert!(pass(&mut retained)?["unchanged"].is_null());
        assert_eq!(pass(&mut retained)?["unchanged"], true);
        let _hold = Lock::acquire(&node.base.join("maintenance.lock"), true)?;
        assert!(pass(&mut retained)?["deferred"].is_string());
        drop(group);
        Ok(())
    }
}
