//! Local transactional snapshot catalog.

mod catalog;
mod fault;
mod gc;
mod index;
mod model;
mod query;
mod rewrite;

pub use catalog::{Catalog, Inspection};
pub use gc::orphans;
pub use model::{Manifest, Mode, Snapshot, Spec};
use model::{ManifestRef, Metadata};
pub use query::Scan;

use anyhow::{Context, Result, ensure};
use icepack_compact::{DataFile, Layout};
use icepack_memory::Batch;
use icepack_state::{Decision, Offset, Partition, Schema};
use rusqlite::{Connection, TransactionBehavior, params};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
};

pub struct Warehouse {
    root: PathBuf,
    db: Connection,
    merge: Option<duckdb::Connection>,
    _lease: File,
    spec: Spec,
    stream: String,
    last: Option<Offset>,
    pending: Schema,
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

/// Memory DuckDB may use for copy-on-write merges before it spills to disk.
const MERGE_MEMORY: &str = "256MB";

fn open_merge(root: &Path) -> Result<duckdb::Connection> {
    let merge = duckdb::Connection::open_in_memory()?;
    let spill = root.join("merge.tmp");
    let spill = spill.to_str().context("non-UTF-8 warehouse path")?;
    merge.execute_batch(&format!(
        "SET memory_limit='{MERGE_MEMORY}'; SET temp_directory='{}'; SET preserve_insertion_order=false;",
        spill.replace('\'', "''")
    ))?;
    Ok(merge)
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
            merge: None,
            _lease: guard,
            spec,
            stream: stream.into(),
            last,
            pending: Schema::default(),
        })
    }

    pub fn durable_offset(&self) -> Result<i64> {
        Ok(index::checkpoint(&self.db, &self.stream)?.map_or(-1, Offset::get))
    }

    pub fn stage(&mut self, batch: Batch<'_>) -> Result<(u64, u64)> {
        let last = batch.offset().after(self.last)?;
        let mut pending = self.pending.clone();
        pending.extend(batch.schema())?;
        let tx = self.db.transaction()?;
        let (mut duplicates, mut stale) = (0, 0);
        {
            let mut stage = index::Stage::new(&tx, self.spec.buckets)?;
            for (e, key, payload) in batch.rows() {
                match stage.row(e, key, payload)? {
                    Decision::Duplicate => duplicates += 1,
                    Decision::Stale => stale += 1,
                    Decision::Apply => (),
                }
            }
        }
        tx.commit()?;
        self.last = Some(last);
        self.pending = pending;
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
            let (parent, prev_path) = catalog::head(&read)?;
            if index::checkpoint(&read, &self.stream)? >= self.last {
                read.execute("DELETE FROM incoming", [])?;
                read.commit()?;
                self.pending = Schema::default();
                return Ok(Published {
                    version: parent,
                    applied: 0,
                    retries: attempt,
                    advanced: false,
                });
            }
            let offset = self.last.context("missing staged offset")?;
            let version = parent + 1;
            let (mut schema, schema_version, mut refs): (_, _, Vec<ManifestRef>) = if parent == 0 {
                (Schema::default(), 0, Vec::new())
            } else {
                let old = Snapshot::load(&self.root, &prev_path, parent)?;
                ensure!(old.spec == self.spec, "snapshot spec mismatch");
                (
                    old.schema.clone(),
                    old.schema_version,
                    old.references(&self.root)?,
                )
            };
            let previous = schema.clone();
            schema.extend(&self.pending)?;
            let schema_version = schema_version + u64::from(schema != previous);
            let applied = index::materialize(&read)?;
            let routes = index::affected(&read, self.spec.buckets)?;
            let mut old: BTreeMap<Partition, Vec<DataFile>> = BTreeMap::new();
            if self.spec.mode == Mode::CopyOnWrite {
                for m in refs
                    .iter()
                    .filter(|m| routes.binary_search(&m.partition).is_ok())
                {
                    let manifest = m.open(&self.root)?;
                    old.entry(m.partition).or_default().extend(manifest.files);
                }
                refs.retain(|m| routes.binary_search(&m.partition).is_err());
                if !old.is_empty() && self.merge.is_none() {
                    self.merge = Some(open_merge(&self.root)?);
                }
            }
            let object = uuid::Uuid::new_v4().to_string();
            let prefix = format!("objects/{object}");
            fs::create_dir(self.root.join(&prefix))?;
            let sink = rewrite::Rewrite {
                db: &read,
                merge: self.merge.as_ref(),
                root: &self.root,
                object: &object,
                schema: &schema,
                layout,
            };
            for route in routes {
                let previous = old.get(&route).map_or(&[][..], Vec::as_slice);
                let files = sink.partition(route, self.spec.mode, previous)?;
                if files.is_empty() {
                    continue;
                }
                hook(Phase::AfterData, attempt)?;
                let path = format!("{prefix}/manifest-{}-{}.json", route.bucket(), route.day());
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
            let metadata = Metadata {
                format: "icepack-local-v2".into(),
                version,
                parent: (parent > 0).then_some(parent),
                schema_version,
                schema,
                spec: self.spec,
                manifest_list: list,
                stream: self.stream.clone(),
                offset,
                applied_keys: applied,
            };
            let staged = Staged::sync(&self.root, object, metadata)?;
            read.commit()?;
            hook(Phase::BeforePublish, attempt)?;
            if !staged.publish(&mut self.db, |phase| hook(phase, attempt))? {
                continue;
            }
            self.pending = Schema::default();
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

struct Staged {
    object: String,
    path: String,
    metadata: Metadata,
}

impl Staged {
    fn sync(root: &Path, object: String, metadata: Metadata) -> Result<Self> {
        let path = format!("objects/{object}/snapshot.json");
        model::store(root, &path, &metadata)?;
        File::open(root.join("objects").join(&object))?.sync_all()?;
        File::open(root.join("objects"))?.sync_all()?;
        Ok(Self {
            object,
            path,
            metadata,
        })
    }

    fn publish(
        self,
        db: &mut Connection,
        mut hook: impl FnMut(Phase) -> Result<()>,
    ) -> Result<bool> {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version = self.metadata.version;
        if tx.execute(
            "UPDATE head SET version=?,path=? WHERE slot=1 AND version=?",
            params![version, self.path, self.metadata.parent.unwrap_or(0)],
        )? == 0
        {
            tx.rollback()?;
            return Ok(false);
        }
        hook(Phase::AfterHead)?;
        index::apply(&tx, &self.metadata.stream, self.metadata.offset)?;
        tx.execute(
            "INSERT INTO history VALUES(?,?)",
            params![version, self.object],
        )?;
        hook(Phase::BeforeCommit)?;
        tx.commit()?;
        Ok(true)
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
