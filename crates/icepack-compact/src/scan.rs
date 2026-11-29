use anyhow::{Result, ensure};
use arrow_array::Int64Array;
use bytes::Bytes;
use icepack_state::Event;
use parquet::{
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
    errors::Result as PResult,
    file::{
        reader::{ChunkReader, Length},
        statistics::Statistics,
    },
};
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::{Bound, Content, DataFile, bounds};

struct Meter(File, Arc<AtomicU64>);
struct Count<R>(R, Arc<AtomicU64>);
impl<R: Read> Read for Count<R> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(b)?;
        self.1.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}
impl Length for Meter {
    fn len(&self) -> u64 {
        Length::len(&self.0)
    }
}
impl ChunkReader for Meter {
    type T = Count<<File as ChunkReader>::T>;
    fn get_read(&self, start: u64) -> PResult<Self::T> {
        Ok(Count(self.0.get_read(start)?, self.1.clone()))
    }
    fn get_bytes(&self, start: u64, n: usize) -> PResult<Bytes> {
        let b = self.0.get_bytes(start, n)?;
        self.1.fetch_add(b.len() as u64, Ordering::Relaxed);
        Ok(b)
    }
}

pub enum Change {
    Row(Event),
    Remove(i64, i64),
}

impl DataFile {
    pub fn may_contain(&self, shop: i64) -> bool {
        let v = Bound::Integer(shop);
        self.columns.get("shop_id").is_none_or(|s| {
            s.min.as_ref().is_none_or(|lo| lo <= &v) && s.max.as_ref().is_none_or(|hi| hi >= &v)
        })
    }

    pub fn verify(&self, path: &Path) -> Result<()> {
        let file = File::open(path)?;
        ensure!(
            file.metadata()?.len() == self.bytes,
            "file length mismatch: {}",
            self.path
        );
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let m = builder.metadata();
        ensure!(
            m.file_metadata().num_rows() as u64 == self.records
                && m.num_row_groups() == self.row_groups
                && bounds(m)? == self.columns,
            "manifest/footer mismatch: {}",
            self.path
        );
        Ok(())
    }

    pub fn scan(
        &self,
        path: &Path,
        shop: i64,
        mut f: impl FnMut(Change) -> Result<()>,
    ) -> Result<u64> {
        let count = Arc::new(AtomicU64::new(0));
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(Meter(File::open(path)?, count.clone()))?;
        let groups = reader
            .metadata()
            .row_groups()
            .iter()
            .enumerate()
            .filter_map(|(i, rg)| {
                let keep = match rg.column(0).statistics() {
                    Some(Statistics::Int64(s)) => {
                        s.min_opt().is_none_or(|lo| *lo <= shop)
                            && s.max_opt().is_none_or(|hi| *hi >= shop)
                    }
                    _ => true,
                };
                keep.then_some(i)
            })
            .collect();
        for batch in reader.with_row_groups(groups).build()? {
            let batch = batch?;
            match self.content {
                Content::Data => icepack_memory::visit(&batch, |e| {
                    if e.shop_id == shop {
                        f(Change::Row(e))
                    } else {
                        Ok(())
                    }
                })?,
                Content::EqualityDelete => {
                    ensure!(batch.num_columns() == 2, "invalid equality-delete schema");
                    let a = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| anyhow::anyhow!("invalid shop_id"))?;
                    let b = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| anyhow::anyhow!("invalid id"))?;
                    for i in 0..batch.num_rows() {
                        if a.value(i) == shop {
                            f(Change::Remove(shop, b.value(i)))?;
                        }
                    }
                }
            }
        }
        Ok(count.load(Ordering::Relaxed))
    }
}
