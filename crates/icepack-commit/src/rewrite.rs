use anyhow::{Context, Result, ensure};
use icepack_compact::{Content, DataFile, Destination, Layout, write_files};
use icepack_state::{Event, Op, Partition, RowKey, Schema, Seq};
use rusqlite::{Connection, params};
use std::{cmp::Ordering, path::Path};

use crate::{Mode, model::object_path};

pub(super) struct Rewrite<'a> {
    pub db: &'a Connection,
    pub merge: Option<&'a duckdb::Connection>,
    pub root: &'a Path,
    pub object: &'a str,
    pub schema: &'a Schema,
    pub layout: Layout,
}

const LIVE: &str = "SELECT key,f,p,i,op,version,payload FROM winners
    WHERE bucket=?1 AND day=?2 AND op<>2";
const REMOVED: &str = "SELECT key,f,p,i,2 AS op,version,payload FROM winners
    WHERE old_bucket=?1 AND old_day=?2";

impl Rewrite<'_> {
    pub fn partition(
        &self,
        route: Partition,
        mode: Mode,
        old: &[DataFile],
    ) -> Result<Vec<DataFile>> {
        match mode {
            Mode::MergeOnRead => {
                let mut files = self.write(route, Content::EqualityDelete, REMOVED, &[])?;
                files.extend(self.write(route, Content::Data, LIVE, &[])?);
                Ok(files)
            }
            Mode::CopyOnWrite if old.is_empty() => self.write(route, Content::Data, LIVE, old),
            Mode::CopyOnWrite => {
                // Same-partition updates replace their old key directly. Moves
                // and deletes also need a removal on the previous route.
                let sql = format!(
                    "{LIVE} UNION ALL {REMOVED}
                    AND (op=2 OR bucket<>?1 OR day<>?2)"
                );
                self.write(route, Content::Data, &sql, old)
            }
        }
    }

    fn write(
        &self,
        partition: Partition,
        content: Content,
        sql: &str,
        old: &[DataFile],
    ) -> Result<Vec<DataFile>> {
        let dst = Destination {
            root: self.root,
            object: self.object,
            partition,
            schema: self.schema,
            content,
        };
        let mut stmt = self.db.prepare_cached(&format!("{sql} ORDER BY key"))?;
        let mut rows = stmt.query(params![partition.bucket(), partition.day()])?;
        let changes = std::iter::from_fn(|| {
            rows.next().transpose().map(|r| {
                let r = r?;
                let event = Event {
                    seq: Seq {
                        file: r.get(1)?,
                        pos: r.get(2)?,
                        index: r.get(3)?,
                    },
                    op: Op::try_from(r.get::<_, u8>(4)?)?,
                    version: r.get(5)?,
                    keys: self.schema.keys.clone(),
                    row: serde_json::from_str(r.get_ref(6)?.as_str()?)?,
                };
                Ok((r.get::<_, Vec<u8>>(0)?, event))
            })
        });
        if old.is_empty() {
            return write_files(dst, self.layout, changes.map(|r| r.map(|(_, e)| e)));
        }

        let paths = old
            .iter()
            .map(|file| {
                ensure!(
                    file.content == Content::Data,
                    "unexpected delete file in copy-on-write"
                );
                let path = object_path(self.root, &file.path)?;
                let path = path.to_str().context("non-UTF-8 object path")?;
                Ok(format!("'{}'", path.replace('\'', "''")))
            })
            .collect::<Result<Vec<_>>>()?;
        let keys = self
            .schema
            .keys
            .iter()
            .map(|name| {
                let col = self
                    .schema
                    .columns
                    .iter()
                    .find(|c| c.name == *name)
                    .context("missing key column")?;
                Ok(format!("\"{}\"", col.physical().replace('"', "\"\"")))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut read = self
            .merge
            .context("missing DuckDB connection")?
            .prepare(&format!(
                "SELECT * FROM read_parquet([{}], union_by_name=true) ORDER BY {}",
                paths.join(","),
                keys.join(",")
            ))?;
        let previous = read.stream_arrow([])?.flat_map(|batch| {
            let mut out = Vec::new();
            let result = batch.map_err(anyhow::Error::from).and_then(|batch| {
                icepack_memory::visit(&batch, self.schema, false, |e| {
                    out.push(Ok((e.key()?, e)));
                    Ok(())
                })
            });
            if let Err(err) = result {
                out.push(Err(err));
            }
            out
        });
        write_files(dst, self.layout, merge(previous, changes))
    }
}

/// Both cursors are partition-local and sorted. No global changed-key table
/// or per-partition hash set; at most one row of lookahead on either side.
fn merge(
    previous: impl Iterator<Item = Result<(RowKey, Event)>>,
    changes: impl Iterator<Item = Result<(Vec<u8>, Event)>>,
) -> impl Iterator<Item = Result<Event>> {
    let mut previous = previous.peekable();
    let mut changes = changes.peekable();
    std::iter::from_fn(move || {
        loop {
            let ordering = match (previous.peek(), changes.peek()) {
                (None, None) => return None,
                (Some(Err(_)), _) | (Some(_), None) => Ordering::Less,
                (_, Some(Err(_))) | (None, Some(_)) => Ordering::Greater,
                (Some(Ok((a, _))), Some(Ok((b, _)))) => a.bytes().cmp(b),
            };
            match ordering {
                Ordering::Less => return previous.next().map(|r| r.map(|(_, e)| e)),
                Ordering::Equal => {
                    previous.next();
                }
                Ordering::Greater => {}
            }
            match changes.next()? {
                Ok((_, e)) if e.op == Op::Delete => continue,
                Ok((_, e)) => return Some(Ok(e)),
                Err(err) => return Some(Err(err)),
            }
        }
    })
}
