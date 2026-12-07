//! Debezium change envelopes from the Postgres connector.

use anyhow::{Context, Result, bail};
use icepack_state::{Event, Op, Seq};
use serde::Deserialize;

#[derive(Deserialize)]
struct Envelope {
    before: Option<Row>,
    after: Option<Row>,
    source: Source,
    op: String,
}

#[derive(Deserialize)]
struct Source {
    lsn: u64,
}

#[derive(Deserialize)]
struct Row {
    shop_id: i64,
    id: i64,
    day: i32,
    amount: i64,
    status: String,
    currency: String,
    note: Option<String>,
}

/// Decodes one schemaless JSON envelope. A delete needs the old row, so the
/// source table must use `REPLICA IDENTITY FULL`.
pub fn decode(payload: &[u8]) -> Result<Event> {
    let Envelope {
        before,
        after,
        source,
        op,
    } = serde_json::from_slice(payload).context("invalid Debezium envelope")?;
    let (op, row) = match op.as_str() {
        "c" | "r" => (Op::Insert, after),
        "u" => (Op::Update, after),
        "d" => (Op::Delete, before),
        other => bail!("unsupported Debezium operation {other:?}"),
    };
    let row = row.context("Debezium envelope has no row image")?;
    let event = Event {
        shop_id: row.shop_id,
        id: row.id,
        // A Postgres LSN is a WAL file number and a byte offset within it.
        seq: Seq {
            file: (source.lsn >> 32) as u32,
            pos: (source.lsn & 0xffff_ffff) as i64,
            index: 0,
        },
        op,
        day: row.day,
        version: 2,
        amount: row.amount,
        status: row.status,
        currency: row.currency,
        note: row.note,
    };
    event.validate()?;
    Ok(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(op: &str, before: &str, after: &str, lsn: u64) -> String {
        format!(
            r#"{{"before":{before},"after":{after},"source":{{"connector":"postgresql","lsn":{lsn},"txId":7}},"transaction":null,"op":"{op}","ts_ms":1}}"#
        )
    }

    const ROW: &str = r#"{"shop_id":3,"id":9,"day":20000,"amount":5000000000,"status":"settled","currency":"CAD","note":null}"#;

    #[test]
    fn operations_map_to_row_images_and_lsn_order() -> Result<()> {
        let insert = decode(envelope("c", "null", ROW, (2 << 32) + 40).as_bytes())?;
        assert_eq!((insert.op, insert.shop_id, insert.id), (Op::Insert, 3, 9));
        assert_eq!((insert.seq.file, insert.seq.pos), (2, 40));
        assert_eq!((insert.amount, insert.note), (5_000_000_000, None));

        let snapshot = decode(envelope("r", "null", ROW, 1).as_bytes())?;
        assert_eq!(snapshot.op, Op::Insert);
        let update = decode(envelope("u", ROW, ROW, (2 << 32) + 41).as_bytes())?;
        assert_eq!(update.op, Op::Update);
        let delete = decode(envelope("d", ROW, "null", (3 << 32) + 1).as_bytes())?;
        assert_eq!((delete.op, delete.id), (Op::Delete, 9));
        assert!(insert.seq < update.seq && update.seq < delete.seq);
        Ok(())
    }

    #[test]
    fn rejects_envelopes_without_a_usable_row() {
        for (bad, expected) in [
            (envelope("d", "null", "null", 1), "no row image"),
            (envelope("t", "null", "null", 1), "unsupported"),
            ("{}".into(), "invalid Debezium envelope"),
            (
                envelope("c", "null", &ROW.replace("\"id\":9", "\"id\":-1"), 1),
                "negative",
            ),
        ] {
            let error = decode(bad.as_bytes()).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }
}
