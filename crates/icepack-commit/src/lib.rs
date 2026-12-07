//! Local transactional snapshot catalog.

mod catalog;
mod fault;
mod gc;
mod index;
mod query;
pub use catalog::{Catalog, Inspection};
pub use gc::orphans;
pub use query::Scan;
mod model;
mod rewrite;
pub use model::{Manifest, ManifestRef, Mode, Snapshot, Spec};
use model::{load, object_path};

use anyhow::{Result, ensure};
use arrow_array::RecordBatch;
use icepack_compact::Layout;
use icepack_state::Decision;
use rusqlite::{Connection, TransactionBehavior, params};
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
};

pub struct Warehouse {
    root: PathBuf,
    db: Connection,
    _lease: File,
    spec: Spec,
    stream: String,
    last: i64,
    version: u8,
}

pub(crate) fn lease(root: &Path) -> Result<File> {
    lock_file(&root.join("objects.lock"))
}

fn lock_file(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?)
}

impl Warehouse {
    pub fn open(root: &Path, spec: Spec, stream: &str) -> Result<Self> {
        ensure!(
            !stream.is_empty() && stream.len() <= 512,
            "invalid stream identity"
        );
        fs::create_dir_all(root)?;
        let guard = lease(root)?;
        guard.lock_shared()?;
        // The initial WAL transition can return SQLITE_BUSY immediately even
        // with a busy timeout. Serialize bootstrap only, not encoding or CAS.
        let bootstrap = lock_file(&root.join("bootstrap.lock"))?;
        bootstrap.lock()?;
        fs::create_dir_all(root.join("objects"))?;
        let db = Connection::open(root.join("catalog.sqlite"))?;
        index::configure(&db)?;
        db.execute(
            "INSERT OR IGNORE INTO head VALUES(1,0,'',?,?)",
            params![spec.buckets.get(), spec.mode.label()],
        )?;
        let valid: bool = db.query_row(
            "SELECT buckets=? AND mode=? FROM head WHERE slot=1",
            params![spec.buckets.get(), spec.mode.label()],
            |r| r.get(0),
        )?;
        ensure!(valid, "table partition count and write mode are immutable");
        File::open(root)?.sync_all()?;
        drop(bootstrap);
        let last = index::checkpoint(&db, stream)?;
        Ok(Self {
            root: root.into(),
            db,
            _lease: guard,
            spec,
            stream: stream.into(),
            last,
            version: 1,
        })
    }

    pub fn durable_offset(&self) -> Result<i64> {
        index::checkpoint(&self.db, &self.stream)
    }

    pub fn stage(&mut self, batch: RecordBatch, last_offset: i64) -> Result<(u64, u64)> {
        ensure!(
            last_offset > self.last && batch.num_rows() > 0,
            "invalid batch offset or empty batch"
        );
        let tx = self.db.transaction()?;
        let (mut duplicates, mut stale) = (0, 0);
        let mut version = self.version;
        {
            let mut stage = index::Stage::new(&tx, self.spec.buckets)?;
            icepack_memory::visit(&batch, |e| {
                version = version.max(e.version);
                match stage.row(e)? {
                    Decision::Duplicate => duplicates += 1,
                    Decision::Stale => stale += 1,
                    Decision::Apply => (),
                }
                Ok(())
            })?;
        }
        tx.commit()?;
        self.last = last_offset;
        self.version = version;
        Ok((duplicates, stale))
    }

    pub fn commit(&mut self, layout: Layout) -> Result<Published> {
        self.commit_with(layout, |phase, _| {
            fault::check(phase);
            Ok(())
        })
    }

    pub fn commit_with(
        &mut self,
        layout: Layout,
        mut hook: impl FnMut(Phase, usize) -> Result<()>,
    ) -> Result<Published> {
        layout.validate()?;
        for attempt in 0..16 {
            // Keep a stable WAL read view while encoding. No main-database
            // write lock is held during filesystem I/O.
            let read = self.db.transaction()?;
            let (parent, prev_path): (i64, String) =
                read.query_row("SELECT version,path FROM head WHERE slot=1", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
            if index::checkpoint(&read, &self.stream)? >= self.last {
                read.execute("DELETE FROM incoming", [])?;
                read.commit()?;
                return Ok(Published {
                    version: parent,
                    applied: 0,
                    retries: attempt,
                    advanced: false,
                });
            }
            let applied = index::materialize(&read)?;
            let object = uuid::Uuid::new_v4().to_string();
            let prefix = format!("objects/{object}");
            fs::create_dir(self.root.join(&prefix))?;
            let version = parent + 1;
            let mut schema = self.version;
            let mut refs: Vec<ManifestRef> = if parent == 0 {
                Vec::new()
            } else {
                let old: Snapshot = load(&self.root, &prev_path)?;
                schema = schema.max(old.schema_version);
                load(&self.root, &old.manifest_list)?
            };
            let routes = index::affected(&read)?;
            if self.spec.mode == Mode::CopyOnWrite {
                refs.retain(|m| routes.binary_search(&m.partition).is_err());
            }
            let sink = rewrite::Rewrite {
                db: &read,
                root: &self.root,
                object: &object,
                schema,
                layout,
            };
            for route in routes {
                let files = sink.partition(route, self.spec.mode)?;
                if files.is_empty() {
                    continue;
                }
                hook(Phase::AfterData, attempt)?;
                let path = format!("{prefix}/manifest-{}-{}.json", route.bucket, route.day);
                model::store(
                    &self.root,
                    &path,
                    &Manifest {
                        partition: route,
                        version,
                        files,
                    },
                )?;
                refs.push(ManifestRef {
                    partition: route,
                    version,
                    path,
                });
            }
            hook(Phase::AfterFiles, attempt)?;
            let list = format!("{prefix}/manifest-list.json");
            model::store(&self.root, &list, &refs)?;
            let path = format!("{prefix}/snapshot.json");
            let snapshot = Snapshot {
                format: "icepack-local-v1".into(),
                version,
                parent: (parent > 0).then_some(parent),
                schema_version: schema,
                spec: self.spec,
                manifest_list: list,
                stream: self.stream.clone(),
                offset: self.last,
                applied_keys: applied,
            };
            model::store(&self.root, &path, &snapshot)?;
            File::open(self.root.join(&prefix))?.sync_all()?;
            File::open(self.root.join("objects"))?.sync_all()?;
            read.commit()?;
            hook(Phase::BeforePublish, attempt)?;

            let tx = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            if tx.execute(
                "UPDATE head SET version=?,path=? WHERE slot=1 AND version=?",
                params![version, path, parent],
            )? == 0
            {
                tx.rollback()?;
                continue;
            }
            hook(Phase::AfterHead, attempt)?;
            index::apply(&tx, &self.stream, self.last)?;
            tx.execute("INSERT INTO history VALUES(?,?)", params![version, object])?;
            hook(Phase::BeforeCommit, attempt)?;
            tx.commit()?;
            hook(Phase::AfterCommit, attempt)?;
            return Ok(Published {
                version,
                applied,
                retries: attempt,
                advanced: true,
            });
        }
        anyhow::bail!(
            "catalog advanced during 16 consecutive attempts; checkpoint was not advanced"
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    /// A partition's Parquet files are written and synced; its manifest is not.
    AfterData,
    /// Every data file and manifest is written and synced.
    AfterFiles,
    /// The manifest list and snapshot are synced; the catalog is untouched.
    BeforePublish,
    /// Inside the catalog transaction: the head points at the new snapshot.
    AfterHead,
    /// Inside the catalog transaction: key state and offset are written too.
    BeforeCommit,
    /// The catalog transaction committed; the caller has not been told.
    AfterCommit,
}

#[derive(Debug)]
pub struct Published {
    pub version: i64,
    pub applied: u64,
    pub retries: usize,
    pub advanced: bool,
}
