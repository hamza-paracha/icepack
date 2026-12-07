use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt32Array,
};
use arrow_cast::cast;
use arrow_schema::DataType;
use icepack_compact::{Content, DataFile, Destination, Layout, write_files};
use icepack_state::{Event, Op, Partition, Seq};
use rusqlite::{Connection, params};
use std::{iter::Peekable, path::Path};

use crate::{Mode, model::object_path};

pub struct Rewrite<'a> {
    pub db: &'a Connection,
    pub merge: &'a duckdb::Connection,
    pub root: &'a Path,
    pub object: &'a str,
    pub schema: u8,
    pub layout: Layout,
}

/// Loads the keys this commit changes into DuckDB so copy-on-write rewrites
/// can drop their old versions while scanning the previous Parquet files.
pub fn load_changed(db: &Connection, merge: &duckdb::Connection) -> Result<()> {
    merge.execute_batch("CREATE OR REPLACE TEMP TABLE changed(shop_id BIGINT, id BIGINT)")?;
    let mut appender = merge.appender("changed")?;
    let mut stmt = db.prepare("SELECT shop,id FROM winners")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        appender.append_row(duckdb::params![
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?
        ])?;
    }
    appender.flush()?;
    Ok(())
}

impl Rewrite<'_> {
    /// Writes the files that replace (copy-on-write) or amend (merge-on-read)
    /// one partition. `old` lists the partition's current data files.
    pub fn partition(
        &self,
        route: Partition,
        mode: Mode,
        old: &[DataFile],
    ) -> Result<Vec<DataFile>> {
        let mut files = Vec::new();
        let mut fresh = self.db.prepare_cached(
            "SELECT payload FROM winners WHERE bucket=?1 AND day=?2 AND dead=0 ORDER BY shop,id",
        )?;
        let mut fresh = fresh.query(params![route.bucket, route.day])?;
        let fresh = std::iter::from_fn(|| match fresh.next() {
            Ok(Some(row)) => Some((|| Ok(serde_json::from_str(row.get_ref(0)?.as_str()?)?))()),
            Ok(None) => None,
            Err(e) => Some(Err(e.into())),
        });
        match mode {
            Mode::MergeOnRead => {
                files.extend(self.write(route, Content::EqualityDelete, self.replaced(route)?)?);
                files.extend(self.write(route, Content::Data, fresh)?);
            }
            Mode::CopyOnWrite => {
                let paths = old
                    .iter()
                    .map(|f| {
                        ensure!(
                            f.content == Content::Data,
                            "copy-on-write partition has delete files"
                        );
                        let path = object_path(self.root, &f.path)?;
                        let path = path.to_str().context("non-UTF-8 object path")?;
                        Ok(format!("'{}'", path.replace('\'', "''")))
                    })
                    .collect::<Result<Vec<_>>>()?;
                if paths.is_empty() {
                    files.extend(self.write(route, Content::Data, fresh)?);
                } else {
                    // DuckDB scans and sorts the unchanged rows straight from
                    // the old files, spilling past its memory limit, so the
                    // catalog never has to keep a copy of every row.
                    let mut stmt = self.merge.prepare(&format!(
                        "SELECT * REPLACE (CAST(amount AS BIGINT) AS amount)
                        FROM read_parquet([{}], union_by_name=true) o
                        WHERE NOT EXISTS(SELECT 1 FROM changed c WHERE c.shop_id=o.shop_id AND c.id=o.id)
                        ORDER BY shop_id,id",
                        paths.join(",")
                    ))?;
                    let survivors = stmt.stream_arrow([])?.flat_map(|batch| match batch {
                        Ok(batch) => match events(&batch) {
                            Ok(rows) => rows.into_iter().map(Ok).collect(),
                            Err(e) => vec![Err(e)],
                        },
                        Err(e) => vec![Err(e.into())],
                    });
                    files.extend(self.write(route, Content::Data, Merge::new(survivors, fresh))?);
                }
            }
        }
        Ok(files)
    }

    fn replaced(&self, route: Partition) -> Result<Vec<Result<Event>>> {
        let mut stmt = self.db.prepare_cached(
            "SELECT s.shop,s.id FROM state s JOIN winners w USING(shop,id)
            WHERE s.bucket=?1 AND s.day=?2 AND s.dead=0 ORDER BY 1,2",
        )?;
        let rows = stmt.query_map(params![route.bucket, route.day], |r| {
            Ok(key(r.get(0)?, r.get(1)?, route.day))
        })?;
        Ok(rows.map(|r| r.map_err(Into::into)).collect())
    }

    fn write(
        &self,
        partition: Partition,
        content: Content,
        input: impl IntoIterator<Item = Result<Event>>,
    ) -> Result<Vec<DataFile>> {
        write_files(
            Destination {
                root: self.root,
                object: self.object,
                partition,
                schema_version: self.schema,
                content,
            },
            self.layout,
            input,
        )
    }
}

/// An equality delete only stores the key; the other fields are placeholders.
fn key(shop_id: i64, id: i64, day: i32) -> Event {
    Event {
        shop_id,
        id,
        seq: Seq {
            file: 0,
            pos: 0,
            index: 0,
        },
        op: Op::Delete,
        day,
        version: 1,
        amount: 0,
        status: String::new(),
        currency: String::new(),
        note: None,
    }
}

/// Merges two streams sorted by key whose key sets are disjoint.
struct Merge<A: Iterator, B: Iterator> {
    a: Peekable<A>,
    b: Peekable<B>,
}

impl<A, B> Merge<A, B>
where
    A: Iterator<Item = Result<Event>>,
    B: Iterator<Item = Result<Event>>,
{
    fn new(a: A, b: B) -> Self {
        Self {
            a: a.peekable(),
            b: b.peekable(),
        }
    }
}

impl<A, B> Iterator for Merge<A, B>
where
    A: Iterator<Item = Result<Event>>,
    B: Iterator<Item = Result<Event>>,
{
    type Item = Result<Event>;

    fn next(&mut self) -> Option<Result<Event>> {
        let take_a = match (self.a.peek(), self.b.peek()) {
            (None, None) => return None,
            (Some(_), None) | (Some(Err(_)), _) => true,
            (None, Some(_)) | (_, Some(Err(_))) => false,
            (Some(Ok(a)), Some(Ok(b))) => (a.shop_id, a.id) < (b.shop_id, b.id),
        };
        if take_a { self.a.next() } else { self.b.next() }
    }
}

fn column(batch: &RecordBatch, name: &str, ty: &DataType) -> Result<Option<ArrayRef>> {
    batch
        .column_by_name(name)
        .map(|c| Ok(cast(c, ty)?))
        .transpose()
}

macro_rules! typed {
    ($batch:expr, $name:literal, $ty:expr, $array:ty) => {{
        let c = column($batch, $name, &$ty)?.with_context(|| concat!("missing ", $name))?;
        c.as_any()
            .downcast_ref::<$array>()
            .cloned()
            .context($name)?
    }};
}

/// Converts rows DuckDB read from icepack's own Parquet files back to events.
fn events(batch: &RecordBatch) -> Result<Vec<Event>> {
    let shop = typed!(batch, "shop_id", DataType::Int64, Int64Array);
    let id = typed!(batch, "id", DataType::Int64, Int64Array);
    let file = typed!(batch, "log_file", DataType::UInt32, UInt32Array);
    let pos = typed!(batch, "log_pos", DataType::Int64, Int64Array);
    let index = typed!(batch, "event_index", DataType::UInt16, UInt16Array);
    let op = typed!(batch, "op", DataType::UInt8, UInt8Array);
    let day = typed!(batch, "day", DataType::Int32, Int32Array);
    let source = typed!(batch, "schema_version", DataType::UInt8, UInt8Array);
    let amount = typed!(batch, "amount", DataType::Int64, Int64Array);
    let status = typed!(batch, "status", DataType::Utf8, StringArray);
    let currency = typed!(batch, "currency", DataType::Utf8, StringArray);
    let note = column(batch, "note", &DataType::Utf8)?;
    let note = note
        .as_ref()
        .map(|c| c.as_any().downcast_ref::<StringArray>().context("note"))
        .transpose()?;
    (0..batch.num_rows())
        .map(|i| {
            Ok(Event {
                shop_id: shop.value(i),
                id: id.value(i),
                seq: Seq {
                    file: file.value(i),
                    pos: pos.value(i),
                    index: index.value(i),
                },
                op: match op.value(i) {
                    0 => Op::Insert,
                    1 => Op::Update,
                    2 => Op::Delete,
                    _ => anyhow::bail!("invalid op"),
                },
                day: day.value(i),
                version: source.value(i),
                amount: amount.value(i),
                status: status.value(i).into(),
                currency: currency.value(i).into(),
                note: note.filter(|a| !a.is_null(i)).map(|a| a.value(i).into()),
            })
        })
        .collect()
}
