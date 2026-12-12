use anyhow::{Result, ensure};
use icepack_compact::{Change, Content};
use icepack_state::{Event, Kind};
use serde::Serialize;
use std::collections::BTreeMap;

use crate::{Catalog, Snapshot, model::object_path};

#[derive(Debug, Default, Serialize)]
pub struct Scan {
    pub manifests_opened: usize,
    pub files_opened: usize,
    pub parquet_bytes_read: u64,
    pub returned_ndjson_bytes: usize,
    pub live_rows: usize,
    pub read_amplification: Option<f64>,
}

impl Scan {
    pub fn record_rows(&mut self, rows: &[Event], with_metadata: bool) -> Result<()> {
        self.returned_ndjson_bytes = 0;
        for event in rows {
            self.returned_ndjson_bytes +=
                serde_json::to_vec(&event.output(with_metadata))?.len() + 1;
        }
        self.live_rows = rows.len();
        self.read_amplification = (self.returned_ndjson_bytes > 0)
            .then(|| self.parquet_bytes_read as f64 / self.returned_ndjson_bytes as f64);
        Ok(())
    }
}

impl Catalog {
    pub fn scan(
        &self,
        snapshot: &Snapshot,
        shop: impl Into<Option<i64>>,
    ) -> Result<(Scan, Vec<Event>)> {
        let shop = shop.into();
        if shop.is_some() {
            ensure!(
                snapshot.schema.keys.first().is_some_and(|k| k == "shop_id")
                    && snapshot
                        .schema
                        .columns
                        .iter()
                        .any(|c| c.name == "shop_id" && c.kind == Kind::Long),
                "--shop requires an integer shop_id as the first key column"
            );
        }
        let mut report = Scan::default();
        let mut files = Vec::new();
        let bucket = shop.map(|id| (id as u64 % u64::from(snapshot.spec.buckets.get())) as u16);
        for r in snapshot.references(&self.root)? {
            if bucket.is_some_and(|b| r.partition.bucket() != b) {
                continue;
            }
            let manifest = r.open(&self.root)?;
            report.manifests_opened += 1;
            for f in manifest.files {
                if shop.is_none_or(|id| f.may_contain(id)) {
                    files.push((r.version, f));
                }
            }
        }
        // Equality deletes affect strictly older files, even when a key moves
        // between two partitions within the same generation.
        files.sort_by_key(|(v, f)| (*v, f.content == Content::Data));
        let mut live = BTreeMap::new();
        for (_, f) in files {
            report.files_opened += 1;
            report.parquet_bytes_read += f.scan(
                &object_path(&self.root, &f.path)?,
                &snapshot.schema,
                shop,
                |c| {
                    match c {
                        Change::Row(e) => {
                            let old = live.insert(e.key()?, e);
                            ensure!(old.is_none(), "duplicate live key in snapshot");
                        }
                        Change::Remove(id) => {
                            live.remove(&id);
                        }
                    }
                    Ok(())
                },
            )?;
        }
        let rows: Vec<_> = live.into_values().collect();
        report.record_rows(&rows, shop.is_some())?;
        Ok((report, rows))
    }

    pub fn verify(&self, snapshot: &Snapshot) -> Result<usize> {
        let mut checked = 0;
        for m in self.manifests(snapshot)? {
            for f in m.files {
                f.verify(&object_path(&self.root, &f.path)?)?;
                checked += 1;
            }
        }
        Ok(checked)
    }
}
