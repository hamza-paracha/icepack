use anyhow::{Result, ensure};
use icepack_state::{Decision, Event, Op, Partition, Seq, resolve};
use rusqlite::{CachedStatement, Connection, OptionalExtension, params};
use std::num::NonZeroU16;

pub fn configure(db: &Connection) -> Result<()> {
    db.busy_timeout(std::time::Duration::from_secs(30))?;
    db.execute_batch("
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        PRAGMA temp_store=FILE;
        PRAGMA cache_size=-4096;
        PRAGMA temp.cache_size=-2048;
        CREATE TABLE IF NOT EXISTS head (
            slot INTEGER PRIMARY KEY CHECK(slot=1), version INTEGER NOT NULL,
            path TEXT NOT NULL, buckets INTEGER NOT NULL, mode TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS history (version INTEGER PRIMARY KEY, object TEXT UNIQUE NOT NULL);
        CREATE TABLE IF NOT EXISTS checkpoints (stream TEXT PRIMARY KEY, offset INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS state (
            shop INTEGER, id INTEGER, f INTEGER, p INTEGER, i INTEGER,
            bucket INTEGER, day INTEGER, dead INTEGER,
            PRIMARY KEY(shop,id)) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS by_partition ON state(bucket,day,shop,id) WHERE dead=0;
        CREATE TEMP TABLE incoming (
            shop INTEGER, id INTEGER, f INTEGER, p INTEGER, i INTEGER,
            bucket INTEGER, day INTEGER, dead INTEGER, payload TEXT);
        CREATE UNIQUE INDEX temp.incoming_key ON incoming(shop,id);
        CREATE TEMP TABLE winners AS SELECT * FROM incoming WHERE 0;
        CREATE UNIQUE INDEX temp.winner_key ON winners(shop,id);
        CREATE INDEX temp.winner_route ON winners(bucket,day,shop,id);
        CREATE TEMP VIEW delta AS
            SELECT n.* FROM incoming n LEFT JOIN state s USING(shop,id)
            WHERE s.shop IS NULL OR (n.f,n.p,n.i) > (s.f,s.p,s.i);
    ")?;
    // Catalogs written before copy-on-write merges read the old Parquet files
    // kept a JSON copy of every live row. Nothing reads it any more.
    let legacy: bool = db.query_row(
        "SELECT COUNT(*)>0 FROM pragma_table_info('state') WHERE name='payload'",
        [],
        |r| r.get(0),
    )?;
    if legacy {
        db.execute_batch("ALTER TABLE state DROP COLUMN payload")?;
    }
    // A new database only switches to WAL with its first write. If that write
    // fails and SQLite retries the schema, the file stays in rollback-journal
    // mode while the pragma above still answered "wal". Switch again now that
    // the file exists, and refuse to run in any other mode.
    let journal: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
    ensure!(
        journal.eq_ignore_ascii_case("wal"),
        "catalog is in {journal} journal mode, not WAL"
    );
    Ok(())
}

pub fn materialize(db: &Connection) -> Result<u64> {
    db.execute("DELETE FROM winners", [])?;
    Ok(db.execute("INSERT INTO winners SELECT * FROM delta", [])? as u64)
}

pub fn affected(db: &Connection) -> Result<Vec<Partition>> {
    let mut stmt = db.prepare("SELECT bucket,day FROM winners WHERE dead=0 UNION
        SELECT s.bucket,s.day FROM winners w JOIN state s USING(shop,id) WHERE s.dead=0 ORDER BY 1,2")?;
    Ok(stmt
        .query_map([], |r| {
            Ok(Partition {
                bucket: r.get(0)?,
                day: r.get(1)?,
            })
        })?
        .collect::<Result<_, _>>()?)
}

pub struct Stage<'db> {
    lookup: CachedStatement<'db>,
    upsert: CachedStatement<'db>,
    buckets: NonZeroU16,
}

impl<'db> Stage<'db> {
    pub fn new(db: &'db Connection, buckets: NonZeroU16) -> Result<Self> {
        Ok(Self {
            lookup: db.prepare_cached("SELECT f,p,i FROM incoming WHERE shop=?1 AND id=?2")?,
            upsert: db
                .prepare_cached("INSERT OR REPLACE INTO incoming VALUES(?,?,?,?,?,?,?,?,?)")?,
            buckets,
        })
    }

    pub fn row(&mut self, e: Event) -> Result<Decision> {
        e.validate()?;
        let old = self
            .lookup
            .query_row(params![e.shop_id, e.id], |r| {
                Ok(Seq {
                    file: r.get(0)?,
                    pos: r.get(1)?,
                    index: r.get(2)?,
                })
            })
            .optional()?;
        let decision = resolve(old, e.seq);
        if decision == Decision::Apply {
            let route = Partition::of(&e, self.buckets);
            self.upsert.execute(params![
                e.shop_id,
                e.id,
                e.seq.file,
                e.seq.pos,
                e.seq.index,
                route.bucket,
                e.day,
                e.op == Op::Delete,
                serde_json::to_string(&e)?
            ])?;
        }
        Ok(decision)
    }
}

pub fn checkpoint(db: &Connection, stream: &str) -> Result<i64> {
    Ok(db
        .query_row(
            "SELECT offset FROM checkpoints WHERE stream=?",
            [stream],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(-1))
}

pub fn apply(db: &Connection, stream: &str, offset: i64) -> Result<()> {
    ensure!(offset >= checkpoint(db, stream)?, "checkpoint regression");
    // Materialize winners first: delta reads the same table we are updating.
    db.execute_batch("INSERT OR REPLACE INTO state SELECT shop,id,f,p,i,bucket,day,dead FROM winners; DELETE FROM incoming;")?;
    db.execute("INSERT INTO checkpoints VALUES(?,?) ON CONFLICT(stream) DO UPDATE SET offset=excluded.offset", params![stream,offset])?;
    Ok(())
}
