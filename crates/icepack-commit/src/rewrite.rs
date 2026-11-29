use anyhow::Result;
use icepack_compact::{Content, DataFile, Destination, Layout, write_files};
use icepack_state::Partition;
use rusqlite::{Connection, params};
use std::path::Path;

use crate::Mode;

pub struct Rewrite<'a> {
    pub db: &'a Connection,
    pub root: &'a Path,
    pub object: &'a str,
    pub schema: u8,
    pub layout: Layout,
}

impl Rewrite<'_> {
    pub fn partition(&self, route: Partition, mode: Mode) -> Result<Vec<DataFile>> {
        let new = "SELECT shop,id,payload FROM winners WHERE bucket=?1 AND day=?2 AND dead=0";
        let sql = match mode {
            Mode::CopyOnWrite => format!(
                "SELECT s.shop,s.id,s.payload FROM state s
                WHERE s.bucket=?1 AND s.day=?2 AND s.dead=0
                AND NOT EXISTS(SELECT 1 FROM winners w WHERE (s.shop,s.id)=(w.shop,w.id))
                UNION ALL {new} ORDER BY 1,2"
            ),
            Mode::MergeOnRead => format!("{new} ORDER BY 1,2"),
        };
        let mut files = Vec::new();
        if mode == Mode::MergeOnRead {
            files.extend(self.write(route, Content::EqualityDelete, "SELECT s.shop,s.id,s.payload
                FROM state s JOIN winners w USING(shop,id) WHERE s.bucket=?1 AND s.day=?2 AND s.dead=0 ORDER BY 1,2")?);
        }
        files.extend(self.write(route, Content::Data, &sql)?);
        Ok(files)
    }

    fn write(&self, partition: Partition, content: Content, sql: &str) -> Result<Vec<DataFile>> {
        let mut stmt = self.db.prepare_cached(sql)?;
        let mut rows = stmt.query(params![partition.bucket, partition.day])?;
        let input = std::iter::from_fn(|| match rows.next() {
            Ok(Some(row)) => Some((|| Ok(serde_json::from_str(row.get_ref(2)?.as_str()?)?))()),
            Ok(None) => None,
            Err(e) => Some(Err(e.into())),
        });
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
