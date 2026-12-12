use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Spec};
use icepack_ingest::{Frames, MAX_FRAME, Simulation};
use icepack_memory::{Budget, FIXED_BYTES, ROW_BYTES};
use serde_json::{Value, json};
use std::{fs, process::Command};
use tokio::io::BufReader;

fn sim() -> Simulation {
    Simulation {
        seed: 17,
        partition: 0,
        keys: 7,
        window: 1,
        drift_at: 2,
    }
}

#[tokio::test]
async fn framed_input_enforces_size_order_and_source_schema() {
    let first = serde_json::to_string(&sim().at(1).unwrap()).unwrap();
    let cases = [
        (format!("{first}\n{first}\n"), "regression"),
        (
            format!("{first}\n{}", "x".repeat(MAX_FRAME + 1)),
            "frame limit",
        ),
        (
            format!(
                "{first}\n{}",
                first
                    .replace("\"id\":", "\"missing_id\":")
                    .replace("\"offset\":1", "\"offset\":2")
            ),
            "invalid row",
        ),
    ];
    for (input, expected) in cases {
        let mut f = Frames::new(BufReader::with_capacity(3, input.as_bytes()));
        assert_eq!(f.next().await.unwrap().unwrap().offset, 1);
        assert!(f.next().await.unwrap_err().to_string().contains(expected));
    }
    let mut f = Frames::new(BufReader::with_capacity(5, first.as_bytes()));
    assert!(f.next().await.unwrap().is_some());
    assert!(f.next().await.unwrap().is_none());
}

#[tokio::test]
async fn custom_normalized_keys_and_source_metadata_do_not_collide() -> anyhow::Result<()> {
    let input = json!({"offset":0, "event":{
        "seq":{"file":0,"pos":5,"index":0}, "op":"insert", "version":1,
        "sku":"ab", "stock":7,
    }})
    .to_string();
    let mut frames = Frames::new(input.as_bytes()).with_keys(vec!["sku".into()]);
    let event = frames.next().await?.unwrap().event;
    assert_eq!(event.keys, ["sku"]);
    assert_eq!(serde_json::to_value(event.output(true))?["stock"], 7);

    let source = json!({"id":1,"shop_id":3,"op":"purchase","version":"item-v1"});
    let envelope = json!({"op":"c","source":{"lsn":1},"after":source}).to_string();
    let event = Frames::debezium(envelope.as_bytes())
        .next()
        .await?
        .unwrap()
        .event;
    assert_eq!(serde_json::to_value(event.output(true))?, source);
    Ok(())
}

#[tokio::test]
async fn debezium_archive_preserves_order_and_skips_null_tombstones() {
    let row = json!({
        "shop_id": 3, "id": 9, "day": 20000, "amount": 5000000000_i64,
        "status": "settled", "currency": "CAD", "note": null
    });
    let insert = json!({"before": null, "after": row, "source": {"lsn": 7}, "op": "r"});
    let delete = json!({"before": row, "after": null, "source": {"lsn": 9}, "op": "d"});
    let input = format!("{insert}\n  null \r\n{delete}\nnull");
    let mut frames = Frames::debezium(BufReader::with_capacity(5, input.as_bytes()));
    let first = frames.next().await.unwrap().unwrap();
    let second = frames.next().await.unwrap().unwrap();
    assert_eq!(first.offset, 0);
    assert_eq!(second.offset, 2);
    assert_eq!(first.event.op, icepack_state::Op::Insert);
    assert_eq!(second.event.op, icepack_state::Op::Delete);
    assert!(second.event.seq > first.event.seq);
    assert!(frames.next().await.unwrap().is_none());
}

#[test]
fn archive_cli_replays_custom_keys_null_first_columns_and_key_only_deletes() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("users.ndjson");
    fs::write(&input, concat!(
        "{\"op\":\"r\",\"source\":{\"lsn\":1},\"after\":{\"uid\":\"a\",\"enabled\":null}}\n",
        "{\"op\":\"c\",\"source\":{\"lsn\":2},\"after\":{\"uid\":\"b\",\"enabled\":true}}\n",
        "{\"op\":\"u\",\"source\":{\"lsn\":3},\"after\":{\"uid\":\"a\",\"enabled\":false,\"city\":\"Lima\"}}\n",
        "{\"op\":\"d\",\"source\":{\"lsn\":4},\"before\":{\"uid\":\"b\"}}\n",
        "null\n"
    )).unwrap();
    for mode in ["cow", "mor"] {
        let run = |args: &[&str]| {
            let output = Command::new(env!("CARGO_BIN_EXE_icepack"))
                .current_dir(tmp.path())
                .args(["--warehouse", mode])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            serde_json::from_slice::<Value>(&output.stdout).unwrap()
        };
        let ingest = [
            "run",
            "--input",
            "users.ndjson",
            "--stream",
            "users",
            "--format",
            "debezium",
            "--key",
            "uid",
            "--mode",
            mode,
            "--buckets",
            "1",
            "--commit-every",
            "1",
        ];
        assert_eq!(run(&ingest)["committed_offset"], 3);
        assert_eq!(run(&ingest)["commits"], 0);
        assert_eq!(
            run(&["scan", "--rows", "--snapshot", "1"]),
            json!({"uid":"a","enabled":null})
        );
        assert_eq!(
            run(&["scan", "--rows"]),
            json!({"uid":"a","enabled":false,"city":"Lima"})
        );
    }
}

#[test]
fn maximum_width_burst_drains_before_fetch_and_evolves_in_place() {
    let tmp = tempfile::tempdir().unwrap();
    let ceiling = FIXED_BYTES + ROW_BYTES * 7;
    assert!(Budget::new(FIXED_BYTES, 1).is_err());
    let cfg = Settings {
        spec: Spec {
            mode: Mode::CopyOnWrite,
            buckets: 1.try_into().unwrap(),
        },
        layout: Default::default(),
        arrow_bytes: ceiling,
        batch_rows: 1024,
        commit_every: 101,
    };
    let mut p = Pipeline::open(tmp.path(), "bursty", cfg).unwrap();
    let mut changes = Vec::new();
    for i in 0..256 {
        let mut d = sim().at(i).unwrap();
        d.event.row.insert("status".into(), "s".repeat(32).into());
        d.event.row.insert("currency".into(), "c".repeat(8).into());
        if d.event.version == 2 {
            d.event.row.insert("note".into(), "n".repeat(256).into());
        }
        p.push(d, |paused| {
            changes.push(paused);
            Ok(())
        })
        .unwrap();
    }
    let m = p.finish().unwrap();
    assert!(m.peak_arrow_batch_bytes <= ceiling);
    assert_eq!(m.peak_arrow_reserved_bytes, ceiling);
    assert!(m.budget_drains > 25);
    assert_eq!(m.commits, 3);
    assert!(changes.chunks(2).all(|c| c == [true, false]));
    let cat = Catalog::open(tmp.path()).unwrap();
    let snapshot = cat.snapshot(None).unwrap().unwrap();
    assert!(
        snapshot
            .schema
            .columns
            .iter()
            .any(|c| c.name == "note" && c.kind == icepack_state::Kind::String)
    );
}
