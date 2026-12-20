//! Local admission bookkeeping, separate from the native Nix database.
use crate::{
    node::{Journal, Kind, Status},
    util::{failpoint, syncdir},
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    time::Duration,
};

pub struct Admissions(Connection);

impl Admissions {
    /// The caller must fence admission and GC directory replacement for this handle's lifetime.
    pub fn open(directory: &Path) -> Result<Self> {
        fs::create_dir_all(directory)?;
        let mut connection = Connection::open(directory.join("admissions.sqlite"))?;
        connection.busy_timeout(Duration::from_secs(30))?;
        connection.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=EXTRA;")?;
        let version: u32 = connection.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!(
            version <= 1,
            "unsupported admission database version: {version}"
        );
        if version == 0 {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(
                "CREATE TABLE batches (
                    id TEXT PRIMARY KEY NOT NULL,
                    manifest TEXT NOT NULL,
                    plan TEXT NOT NULL,
                    committed INTEGER NOT NULL CHECK(committed IN (0, 1))
                );
                CREATE TABLE paths (
                    path TEXT PRIMARY KEY NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN ('local','symlink','copy','mount-dir','mount-file'))
                ) WITHOUT ROWID;",
            )?;
            tx.execute_batch("PRAGMA user_version=1;")?;
            tx.commit()?;
            syncdir(directory)?;
            if let Some(parent) = directory.parent() {
                syncdir(parent)?;
            }
        }
        connection.execute_batch("CREATE TABLE IF NOT EXISTS relocations (path TEXT PRIMARY KEY NOT NULL, info TEXT NOT NULL) WITHOUT ROWID;")?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS relocated_paths (path TEXT PRIMARY KEY NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('mount-dir','mount-file'))) WITHOUT ROWID;")?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS covered_batches (
                id TEXT PRIMARY KEY NOT NULL,
                plan TEXT NOT NULL
            ) WITHOUT ROWID;",
        )?;
        Ok(Self(connection))
    }

    pub fn queue_relocations(&mut self, paths: &BTreeMap<String, serde_json::Value>) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (path, info) in paths {
            tx.execute(
                "INSERT INTO relocations VALUES (?1,?2) ON CONFLICT(path) DO NOTHING",
                params![path, serde_json::to_string(info)?],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn relocations(&self) -> Result<BTreeMap<String, serde_json::Value>> {
        let rows = self
            .0
            .prepare("SELECT path,info FROM relocations ORDER BY path")?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(path, info)| Ok((path, serde_json::from_str(&info)?)))
            .collect()
    }

    pub fn relocated(&mut self, kinds: &BTreeMap<String, Kind>) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (path, kind) in kinds {
            ensure!(
                matches!(kind, Kind::Local | Kind::MountDir | Kind::MountFile),
                "invalid relocation transition"
            );
            let kind = serde_json::to_value(kind)?.as_str().unwrap().to_owned();
            let previous: String =
                tx.query_row("SELECT kind FROM paths WHERE path=?1", [path], |r| r.get(0))?;
            ensure!(
                previous == "local" || previous == kind,
                "invalid previous relocation kind"
            );
            ensure!(
                tx.execute(
                    "UPDATE paths SET kind=?2 WHERE path=?1",
                    params![path, kind]
                )? == 1,
                "missing relocated path"
            );
            if kind != "local" {
                tx.execute("INSERT INTO relocated_paths VALUES (?1,?2) ON CONFLICT(path) DO UPDATE SET kind=excluded.kind", params![path, kind])?;
            }
            tx.execute("DELETE FROM relocations WHERE path=?1", [path])?;
        }
        failpoint("relocation-before-database-commit");
        tx.commit()?;
        Ok(())
    }

    fn insert(connection: &Connection, journal: &Journal) -> Result<()> {
        let id = journal.manifest.id()?;
        journal.validate(&id)?;
        let mut insert =
            connection.prepare("INSERT INTO paths VALUES (?1, ?2) ON CONFLICT(path) DO NOTHING")?;
        let mut lookup = connection.prepare("SELECT kind FROM paths WHERE path=?1")?;
        for (path, kind) in &journal.plan {
            let kind = serde_json::to_value(kind)?.as_str().unwrap().to_owned();
            insert.execute(params![path, kind])?;
            let previous: String = lookup.query_row([path], |r| r.get(0))?;
            ensure!(previous == kind, "inconsistent admission plan: {path}");
        }
        connection.execute(
            "INSERT INTO batches VALUES (?1, ?2, ?3, ?4)",
            params![
                id,
                serde_json::to_string(&journal.manifest)?,
                serde_json::to_string(&journal.plan)?,
                matches!(journal.status, Status::Committed)
            ],
        )?;
        Ok(())
    }

    pub fn begin(&mut self, journal: &Journal) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::insert(&tx, journal)?;
        failpoint("admissions-before-commit");
        tx.commit()?;
        Ok(())
    }

    pub fn commit(&self, id: &str) -> Result<()> {
        ensure!(
            self.0
                .execute("UPDATE batches SET committed=1 WHERE id=?1", [id])?
                == 1,
            "missing admission batch: {id}"
        );
        Ok(())
    }

    fn decode(
        id: &str,
        manifest: &str,
        plan: &str,
        committed: bool,
        mut relocated: impl FnMut(&String) -> Result<Option<Kind>>,
    ) -> Result<Journal> {
        let mut journal = Journal {
            manifest: serde_json::from_str(manifest)?,
            plan: serde_json::from_str(plan)?,
            status: if committed {
                Status::Committed
            } else {
                Status::Pending
            },
        };
        journal.validate(id)?;
        // A relocation updates every immutable batch containing this local path.
        for (path, kind) in &mut journal.plan {
            if *kind == Kind::Local {
                if let Some(new_kind) = relocated(path)? {
                    *kind = new_kind;
                }
            }
        }
        Ok(journal)
    }

    pub fn get(&self, id: &str) -> Result<Option<Journal>> {
        let row: Option<(String, String, bool)> = self
            .0
            .query_row(
                "SELECT manifest, plan, committed FROM batches WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        row.map(|(manifest, plan, committed)| {
            let mut transition = self
                .0
                .prepare("SELECT kind FROM relocated_paths WHERE path=?1")?;
            let journal = Self::decode(id, &manifest, &plan, committed, |path| {
                let kind: Option<String> = transition.query_row([path], |r| r.get(0)).optional()?;
                Ok(kind
                    .map(|k| serde_json::from_value(serde_json::Value::String(k)))
                    .transpose()?)
            })?;
            ensure!(
                self.known(journal.plan.keys())? == journal.plan,
                "admission index differs from batch plan"
            );
            Ok(journal)
        })
        .transpose()
    }

    pub fn known<'a>(
        &self,
        paths: impl IntoIterator<Item = &'a String>,
    ) -> Result<BTreeMap<String, Kind>> {
        let tx = self.0.unchecked_transaction()?;
        let mut statement = tx.prepare("SELECT kind FROM paths WHERE path=?1")?;
        let mut result = BTreeMap::new();
        for path in paths {
            let kind: Option<String> = statement.query_row([path], |r| r.get(0)).optional()?;
            if let Some(kind) = kind {
                result.insert(
                    path.clone(),
                    serde_json::from_value(serde_json::Value::String(kind))?,
                );
            }
        }
        Ok(result)
    }

    pub fn ids(&self) -> Result<Vec<String>> {
        Ok(self
            .0
            .prepare("SELECT id FROM batches ORDER BY id")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn known_batches(&self) -> Result<BTreeSet<String>> {
        Ok(self
            .0
            .prepare(
                "SELECT id FROM batches WHERE committed=1 UNION SELECT id FROM covered_batches",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    /// Compacted IDs can suppress bootstrap, but are never recovery journal entries.
    pub fn keep_covered_batches(&mut self, previous: &Self) -> Result<()> {
        let retained = self.plan()?;
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut save =
                tx.prepare("INSERT OR IGNORE INTO covered_batches(id,plan) VALUES (?1,?2)")?;
            let mut list = previous.0.prepare(
                "SELECT id,plan FROM covered_batches UNION ALL SELECT id,plan FROM batches WHERE committed=1"
            )?;
            let mut rows = list.query([])?;
            while let Some(row) = rows.next()? {
                let plan = row.get_ref(1)?.as_str()?;
                let paths: BTreeMap<&str, serde::de::IgnoredAny> = serde_json::from_str(plan)?;
                if !paths.is_empty() && paths.keys().all(|p| retained.contains_key(*p)) {
                    save.execute(params![row.get_ref(0)?.as_str()?, plan])?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn pending(&self) -> Result<Vec<String>> {
        Ok(self
            .0
            .prepare("SELECT id FROM batches WHERE committed=0 ORDER BY id")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn plan(&self) -> Result<BTreeMap<String, Kind>> {
        self.kinds("SELECT path,kind FROM paths ORDER BY path")
    }

    fn kinds(&self, sql: &str) -> Result<BTreeMap<String, Kind>> {
        let rows = self
            .0
            .prepare(sql)?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(path, kind)| {
                ensure!(
                    crate::manifest::valid_path(&path),
                    "invalid indexed store path"
                );
                Ok((
                    path,
                    serde_json::from_value(serde_json::Value::String(kind))?,
                ))
            })
            .collect()
    }

    pub fn for_each(&self, mut visit: impl FnMut(Journal) -> Result<()>) -> Result<()> {
        let index = self.plan()?;
        let relocated = self.kinds("SELECT path,kind FROM relocated_paths ORDER BY path")?;
        let mut query = self
            .0
            .prepare("SELECT id,manifest,plan,committed FROM batches ORDER BY id")?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let journal = Self::decode(
                row.get_ref(0)?.as_str()?,
                row.get_ref(1)?.as_str()?,
                row.get_ref(2)?.as_str()?,
                row.get(3)?,
                |path| Ok(relocated.get(path).copied()),
            )?;
            ensure!(
                journal
                    .plan
                    .iter()
                    .all(|(path, kind)| index.get(path) == Some(kind)),
                "admission index differs from batch plan"
            );
            visit(journal)?;
        }
        Ok(())
    }
}
