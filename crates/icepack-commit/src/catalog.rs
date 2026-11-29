use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use crate::{Manifest, ManifestRef, Snapshot, load};

pub struct Catalog {
    pub(crate) root: PathBuf,
    pub(crate) db: Connection,
}

impl Catalog {
    pub fn open(root: &Path) -> Result<Self> {
        let db = Connection::open_with_flags(
            root.join("catalog.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .context("cannot open existing catalog")?;
        db.busy_timeout(std::time::Duration::from_secs(10))?;
        Ok(Self {
            root: root.into(),
            db,
        })
    }

    pub fn snapshot(&self, version: Option<i64>) -> Result<Option<Snapshot>> {
        let path: Option<String> = match version {
            None => self.db.query_row("SELECT NULLIF(path,'') FROM head WHERE slot=1",[],|r|r.get(0))?,
            Some(v) => Some(self.db.query_row("SELECT 'objects/' || object || '/snapshot.json' FROM history WHERE version=?",[v],|r|r.get(0)).optional()?.context("unknown snapshot")?),
        };
        path.map(|p| load(&self.root, &p)).transpose()
    }

    pub fn manifests(&self, snap: &Snapshot) -> Result<Vec<Manifest>> {
        let refs: Vec<ManifestRef> = load(&self.root, &snap.manifest_list)?;
        refs.into_iter()
            .map(|r| {
                let m: Manifest = load(&self.root, &r.path)?;
                ensure!(
                    m.version == r.version
                        && m.partition == r.partition
                        && m.version <= snap.version,
                    "manifest identity mismatch"
                );
                Ok(m)
            })
            .collect()
    }

    pub fn inspect(&self, version: Option<i64>) -> Result<Inspection> {
        let snapshot = self.snapshot(version)?;
        let mut report = Inspection {
            snapshot,
            ..Default::default()
        };
        if let Some(s) = &report.snapshot {
            for m in self.manifests(s)? {
                report.manifests += 1;
                for f in m.files {
                    match f.content {
                        icepack_compact::Content::Data => report.data_files += 1,
                        icepack_compact::Content::EqualityDelete => report.delete_files += 1,
                    }
                    report.physical_records += f.records;
                    report.row_groups += f.row_groups;
                    report.bytes += f.bytes;
                }
            }
        }
        Ok(report)
    }

    pub fn checkpoints(&self) -> Result<BTreeMap<String, i64>> {
        Ok(self
            .db
            .prepare("SELECT stream,offset FROM checkpoints ORDER BY 1")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?)
    }
}

#[derive(Debug, Default, Serialize)]
pub struct Inspection {
    pub snapshot: Option<Snapshot>,
    pub manifests: usize,
    pub data_files: usize,
    pub delete_files: usize,
    pub physical_records: u64,
    pub bytes: u64,
    pub row_groups: usize,
}
