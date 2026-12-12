//! Debezium change envelopes from the Postgres connector.

use anyhow::{Context, Result, bail};
use icepack_state::{Event, Op, Seq};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

type Row = BTreeMap<String, Value>;

#[derive(Deserialize)]
#[serde(untagged)]
enum Message {
    Plain(Envelope),
    Wrapped { payload: Envelope },
}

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

/// Deletes need only the key. The committed index supplies the old partition.
pub fn decode(payload: &[u8], keys: &[String]) -> Result<Event> {
    let Envelope {
        before,
        after,
        source,
        op,
    } = match serde_json::from_slice(payload).context("invalid Debezium envelope")? {
        Message::Plain(e) | Message::Wrapped { payload: e } => e,
    };
    let (op, row) = match op.as_str() {
        "c" | "r" => (Op::Insert, after),
        "u" => (Op::Update, after),
        "d" => (Op::Delete, before),
        other => bail!("unsupported Debezium operation {other:?}"),
    };
    let row = row.context("Debezium envelope has no row image")?;
    let event = Event {
        keys: if keys.is_empty() {
            super::default_keys(&row)
        } else {
            keys.to_vec()
        },
        row,
        // A Postgres LSN is a WAL file number and a byte offset within it.
        seq: Seq {
            file: (source.lsn >> 32) as u32,
            pos: (source.lsn & 0xffff_ffff) as i64,
            index: 0,
        },
        op,
        version: 1,
    };
    event.key()?;
    Ok(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(bytes: &[u8]) -> Result<Event> {
        super::decode(bytes, &[])
    }

    fn envelope(op: &str, before: &str, after: &str, lsn: u64) -> String {
        format!(
            r#"{{"before":{before},"after":{after},"source":{{"connector":"postgresql","lsn":{lsn},"txId":7}},"transaction":null,"op":"{op}","ts_ms":1}}"#
        )
    }

    const ROW: &str = r#"{"shop_id":3,"id":9,"day":20000,"amount":5000000000,"status":"settled","currency":"CAD","note":null}"#;

    #[test]
    fn operations_map_to_row_images_and_lsn_order() -> Result<()> {
        let insert = decode(envelope("c", "null", ROW, (2 << 32) + 40).as_bytes())?;
        assert_eq!(insert.op, Op::Insert);
        assert_eq!(insert.row["shop_id"], 3);
        assert_eq!(insert.row["id"], 9);
        assert_eq!((insert.seq.file, insert.seq.pos), (2, 40));
        assert_eq!(insert.row["amount"], 5_000_000_000i64);
        assert!(insert.row["note"].is_null());

        let snapshot = decode(envelope("r", "null", ROW, 1).as_bytes())?;
        assert_eq!(snapshot.op, Op::Insert);
        let update = decode(envelope("u", ROW, ROW, (2 << 32) + 41).as_bytes())?;
        assert_eq!(update.op, Op::Update);
        let delete = decode(envelope("d", ROW, "null", (3 << 32) + 1).as_bytes())?;
        assert_eq!(delete.op, Op::Delete);
        assert_eq!(delete.row["id"], 9);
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
                envelope("c", "null", &ROW.replace("\"id\":9", "\"id\":null"), 1),
                "primary key",
            ),
        ] {
            let error = decode(bad.as_bytes()).unwrap_err();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }
}
