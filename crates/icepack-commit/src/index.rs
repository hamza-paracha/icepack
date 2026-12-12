use anyhow::{Result, ensure};
use icepack_state::{Decision, Event, Offset, Op, Partition, RowKey, Seq, resolve};
use rusqlite::{CachedStatement, Connection, OptionalExtension, params};
use std::num::NonZeroU16;

pub fn configure(db: &Connection) -> Result<()> {
    db.busy_timeout(std::time::Duration::from_secs(30))?;
    let legacy: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('state') WHERE name='shop')",
        [],
        |r| r.get(0),
    )?;
    ensure!(
        !legacy,
        "v1 warehouse: replay into a new directory for the inferred-schema format"
    );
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
            key BLOB PRIMARY KEY, f INTEGER, p INTEGER, i INTEGER,
            bucket INTEGER, day INTEGER, dead INTEGER) WITHOUT ROWID;
        CREATE TEMP TABLE incoming (
            key BLOB PRIMARY KEY, f INTEGER, p INTEGER, i INTEGER,
            bucket INTEGER, day INTEGER, op INTEGER, version INTEGER, payload TEXT) WITHOUT ROWID;
        CREATE TEMP TABLE winners AS
            SELECT n.*, s.bucket AS old_bucket, s.day AS old_day
            FROM incoming n LEFT JOIN state s USING(key) WHERE 0;
        CREATE INDEX temp.winner_route ON winners(bucket,day,key);
        CREATE INDEX temp.previous_route ON winners(old_bucket,old_day,key) WHERE old_bucket IS NOT NULL;
    ")?;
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
    Ok(db.execute(
        "INSERT INTO winners
        SELECT n.*, CASE WHEN NOT s.dead THEN s.bucket END, CASE WHEN NOT s.dead THEN s.day END
        FROM incoming n LEFT JOIN state s USING(key)
        WHERE s.key IS NULL OR (n.f,n.p,n.i) > (s.f,s.p,s.i)",
        [],
    )? as u64)
}

pub fn affected(db: &Connection, buckets: NonZeroU16) -> Result<Vec<Partition>> {
    let mut stmt = db.prepare(
        "SELECT bucket,day FROM winners WHERE op<>2 UNION
        SELECT old_bucket,old_day FROM winners WHERE old_bucket IS NOT NULL ORDER BY 1,2",
    )?;
    let mut rows = stmt.query([])?;
    let mut routes = Vec::new();
    while let Some(r) = rows.next()? {
        routes.push(Partition::new(r.get(0)?, r.get(1)?, buckets)?);
    }
    Ok(routes)
}

pub struct Stage<'db> {
    buckets: NonZeroU16,
    lookup: CachedStatement<'db>,
    upsert: CachedStatement<'db>,
}

impl<'db> Stage<'db> {
    pub fn new(db: &'db Connection, buckets: NonZeroU16) -> Result<Self> {
        Ok(Self {
            buckets,
            lookup: db.prepare_cached("SELECT f,p,i FROM incoming WHERE key=?")?,
            upsert: db
                .prepare_cached("INSERT OR REPLACE INTO incoming VALUES(?,?,?,?,?,?,?,?,?)")?,
        })
    }

    pub fn row(&mut self, e: &Event, key: &RowKey, payload: &str) -> Result<Decision> {
        let old = self
            .lookup
            .query_row([key.bytes()], |r| {
                Ok(Seq {
                    file: r.get(0)?,
                    pos: r.get(1)?,
                    index: r.get(2)?,
                })
            })
            .optional()?;
        let decision = resolve(old, e.seq);
        if decision == Decision::Apply {
            let partition = e.partition(key, self.buckets);
            self.upsert.execute(params![
                key.bytes(),
                e.seq.file,
                e.seq.pos,
                e.seq.index,
                partition.bucket(),
                partition.day(),
                e.op as u8,
                e.version,
                payload
            ])?;
        }
        Ok(decision)
    }
}

pub fn checkpoint(db: &Connection, stream: &str) -> Result<Option<Offset>> {
    db.query_row(
        "SELECT offset FROM checkpoints WHERE stream=?",
        [stream],
        |r| r.get(0),
    )
    .optional()?
    .map(Offset::new)
    .transpose()
}

pub fn apply(db: &Connection, stream: &str, offset: Offset) -> Result<()> {
    offset.after(checkpoint(db, stream)?)?;
    db.execute(
        "INSERT OR REPLACE INTO state(key,f,p,i,bucket,day,dead)
        SELECT key,f,p,i,bucket,day,op=? FROM winners",
        [Op::Delete as u8],
    )?;
    db.execute("DELETE FROM incoming", [])?;
    db.execute("INSERT INTO checkpoints VALUES(?,?) ON CONFLICT(stream) DO UPDATE SET offset=excluded.offset", params![stream,offset.get()])?;
    Ok(())
}
