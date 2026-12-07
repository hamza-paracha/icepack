//! Partitioned Parquet output.

mod metadata;
mod scan;
use metadata::{Bound, bounds};
pub use metadata::{Bounds, Content, DataFile};
pub use scan::Change;

use anyhow::{Result, ensure};
use icepack_memory::Columns;
use icepack_state::{Event, Partition};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};
use std::{fs::File, path::Path};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    Snappy,
    Zstd,
}

#[derive(Debug, Clone, Copy)]
pub struct Layout {
    pub target_bytes: usize,
    pub group_rows: usize,
    pub codec: Codec,
}

impl Default for Layout {
    fn default() -> Self {
        Self {
            target_bytes: 128 << 20,
            group_rows: 8192,
            codec: Codec::Snappy,
        }
    }
}

impl Layout {
    pub fn validate(self) -> Result<()> {
        ensure!(
            self.target_bytes > 0 && (1..=1_000_000).contains(&self.group_rows),
            "invalid Parquet layout"
        );
        Ok(())
    }

    fn properties(self) -> WriterProperties {
        let codec = match self.codec {
            Codec::Snappy => Compression::SNAPPY,
            Codec::Zstd => Compression::ZSTD(Default::default()),
        };
        let mut props = WriterProperties::builder()
            .set_compression(codec)
            .set_max_row_group_row_count(Some(self.group_rows))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_dictionary_enabled(false);
        for name in ["status", "currency", "op"] {
            props = props.set_column_dictionary_enabled(name.into(), true);
        }
        props.build()
    }
}

pub struct Destination<'a> {
    pub root: &'a Path,
    pub object: &'a str,
    pub partition: Partition,
    pub schema_version: u8,
    pub content: Content,
}

pub fn write_files(
    dst: Destination<'_>,
    layout: Layout,
    events: impl IntoIterator<Item = Result<Event>>,
) -> Result<Vec<DataFile>> {
    layout.validate()?;
    let chunk = layout.group_rows.min(1024);
    let mut input = events.into_iter().peekable();
    let mut files = Vec::new();
    while input.peek().is_some() {
        let kind = match dst.content {
            Content::Data => "data",
            Content::EqualityDelete => "eq",
        };
        let path = format!(
            "objects/{}/b{}-d{}-{}-{}.parquet",
            dst.object,
            dst.partition.bucket,
            dst.partition.day,
            kind,
            files.len()
        );
        let mut writer: Option<ArrowWriter<File>> = None;
        while input.peek().is_some() {
            let mut columns = Columns::new(dst.schema_version, chunk)?;
            for e in input.by_ref().take(chunk) {
                columns.push(&e?)?;
            }
            let mut batch = columns.finish()?;
            if dst.content == Content::EqualityDelete {
                batch = batch.project(&[0, 1])?;
            }
            let w = match &mut writer {
                Some(w) => w,
                None => writer.insert(ArrowWriter::try_new(
                    File::create_new(dst.root.join(&path))?,
                    batch.schema(),
                    Some(layout.properties()),
                )?),
            };
            w.write(&batch)?;
            if w.bytes_written() + w.in_progress_size() >= layout.target_bytes {
                break;
            }
        }
        let mut w = writer.unwrap();
        let meta = w.finish()?;
        w.inner().sync_all()?;
        files.push(DataFile {
            path,
            content: dst.content,
            bytes: w.inner().metadata()?.len(),
            records: meta.file_metadata().num_rows() as u64,
            row_groups: meta.num_row_groups(),
            columns: bounds(&meta)?,
        });
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use icepack_state::{Op, Seq};
    use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Encoding};

    #[test]
    fn parquet_footer_matches_layout_and_rows_round_trip() -> Result<()> {
        let events: Vec<_> = (0..7)
            .map(|id| Event {
                shop_id: 1,
                id,
                seq: Seq {
                    file: 0,
                    pos: id,
                    index: 0,
                },
                op: Op::Insert,
                day: 20_000,
                version: 2,
                amount: 3_000_000_000 + id,
                status: "paid".into(),
                currency: "CAD".into(),
                note: (id % 2 == 0).then(|| "adjusted".into()),
            })
            .collect();
        for (codec, compression) in [
            (Codec::Snappy, Compression::SNAPPY),
            (Codec::Zstd, Compression::ZSTD(Default::default())),
        ] {
            let tmp = tempfile::tempdir()?;
            std::fs::create_dir_all(tmp.path().join("objects/test"))?;
            let files = write_files(
                Destination {
                    root: tmp.path(),
                    object: "test",
                    partition: Partition {
                        bucket: 0,
                        day: 20_000,
                    },
                    schema_version: 2,
                    content: Content::Data,
                },
                Layout {
                    codec,
                    group_rows: 3,
                    ..Layout::default()
                },
                events.iter().cloned().map(Ok),
            )?;
            assert_eq!(files.len(), 1);
            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(
                tmp.path().join(&files[0].path),
            )?)?;
            let groups = reader.metadata().row_groups();
            assert_eq!(
                groups
                    .iter()
                    .map(|group| group.num_rows())
                    .collect::<Vec<_>>(),
                [3, 3, 1]
            );
            for column in groups.iter().flat_map(|group| group.columns()) {
                let name = column.column_descr().name();
                assert_eq!(column.compression(), compression, "{name}");
                assert_eq!(
                    column.encodings().any(|encoding| matches!(
                        encoding,
                        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                    )),
                    matches!(name, "status" | "currency" | "op"),
                    "{name}"
                );
            }
            let mut actual = Vec::new();
            for batch in reader.build()? {
                icepack_memory::visit(&batch?, |event| {
                    actual.push(event);
                    Ok(())
                })?;
            }
            assert_eq!(actual, events);
        }
        Ok(())
    }
}
