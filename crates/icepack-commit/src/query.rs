use anyhow::{Result, ensure};
use icepack_compact::{Change, Content};
use icepack_state::{Event, Partition};
use serde::Serialize;
use std::collections::BTreeMap;

use crate::{Catalog, Manifest, ManifestRef, Snapshot, load, object_path};

#[derive(Debug, Default, Serialize)]
pub struct Scan {
    pub manifests_opened: usize,
    pub files_opened: usize,
    pub parquet_bytes_read: u64,
    pub returned_ndjson_bytes: usize,
    pub live_rows: usize,
    pub read_amplification: Option<f64>,
}

impl Catalog {
    pub fn scan(&self, snapshot: &Snapshot, shop: i64) -> Result<(Scan, Vec<Event>)> {
        ensure!(shop >= 0, "negative shop_id");
        let mut report = Scan::default();
        let refs: Vec<ManifestRef> = load(&self.root, &snapshot.manifest_list)?;
        let mut files = Vec::new();
        let bucket = Partition::bucket_for(shop, snapshot.spec.buckets);
        for r in refs {
            if r.partition.bucket != bucket {
                continue;
            }
            let manifest: Manifest = load(&self.root, &r.path)?;
            report.manifests_opened += 1;
            for f in manifest.files {
                if f.may_contain(shop) {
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
            report.parquet_bytes_read += f.scan(&object_path(&self.root, &f.path)?, shop, |c| {
                match c {
                    Change::Row(e) => {
                        live.insert(e.id, e);
                    }
                    Change::Remove(_, id) => {
                        live.remove(&id);
                    }
                }
                Ok(())
            })?;
        }
        let rows: Vec<_> = live.into_values().collect();
        for e in &rows {
            report.returned_ndjson_bytes += serde_json::to_vec(e)?.len() + 1;
        }
        report.live_rows = rows.len();
        report.read_amplification = (report.returned_ndjson_bytes > 0)
            .then(|| report.parquet_bytes_read as f64 / report.returned_ndjson_bytes as f64);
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
