use anyhow::Result;
use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Phase, Spec, Warehouse};
use icepack_ingest::{Delivery, debezium};
use icepack_memory::{Batch, Prepared};
use icepack_state::{Event, Offset, Partition};
use proptest::prelude::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

fn settings() -> Settings {
    Settings {
        spec: Spec {
            mode: Mode::CopyOnWrite,
            buckets: 3.try_into().unwrap(),
        },
        layout: Default::default(),
        arrow_bytes: 16384,
        batch_rows: 3,
        commit_every: 64,
    }
}

fn change(lsn: u64, op: &str, row: Value) -> Event {
    let image = if op == "d" { "before" } else { "after" };
    let value = json!({"payload": {"source":{"lsn":lsn}, "op":op, (image):row}});
    debezium::decode(
        value.to_string().as_bytes(),
        &["tenant".into(), "item\"code".into()],
    )
    .unwrap()
}

fn item(id: i32, day: i32) -> Value {
    json!({"tenant":id % 2, "item\"code":format!("sku-{}",id / 2),
           "day":day, "active":true, "op":"source", "tags":["new",id], "price":1.25})
}

fn stage(w: &mut Warehouse, offset: i64, events: Vec<Event>) -> Result<()> {
    let rows = events
        .into_iter()
        .map(Prepared::new)
        .collect::<Result<Vec<_>>>()?;
    w.stage(Batch::new(&rows, Offset::new(offset)?)?)?;
    Ok(())
}

fn files(cat: &Catalog, version: i64) -> Result<BTreeMap<Partition, Vec<String>>> {
    let s = cat.snapshot(Some(version))?.unwrap();
    Ok(cat
        .manifests(&s)?
        .into_iter()
        .map(|m| (m.partition, m.files.into_iter().map(|f| f.path).collect()))
        .collect())
}

#[test]
fn untouched_partition_is_not_read_or_rewritten_even_on_schema_change() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut w = Warehouse::open(tmp.path(), settings().spec, "s")?;
    stage(
        &mut w,
        1,
        vec![change(1, "c", item(1, 4)), change(2, "c", item(2, 5))],
    )?;
    w.commit(Default::default())?;
    let cat = Catalog::open(tmp.path())?;
    let before = files(&cat, 1)?;
    let (untouched, paths) = before.iter().find(|(p, _)| p.day() == 5).unwrap();
    let original = tmp.path().join(&paths[0]);
    let hidden = original.with_extension("hidden");
    fs::rename(&original, &hidden)?;
    let mut updated = item(1, 4);
    updated["added"] = json!(12);
    stage(
        &mut w,
        3,
        vec![change(3, "u", updated), change(1, "d", item(2, 5))],
    )?;
    w.commit(Default::default())?;
    fs::rename(&hidden, &original)?;
    let after = files(&cat, 2)?;
    assert_eq!(after[untouched], *paths);
    assert_eq!(
        after
            .iter()
            .filter(|(p, paths)| before[p] != **paths)
            .count(),
        1
    );
    let old = cat.snapshot(Some(1))?.unwrap();
    assert!(
        cat.scan(&old, None)?
            .1
            .iter()
            .all(|e| !e.row.contains_key("added"))
    );
    let latest = cat.snapshot(None)?.unwrap();
    let rows = cat.scan(&latest, None)?.1;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].row["added"], Value::Null);
    assert_eq!(rows[1].row["added"], 12);
    stage(&mut w, 4, vec![change(3, "u", item(1, 9))])?;
    assert_eq!(w.commit(Default::default())?.applied, 0);
    assert_eq!(files(&cat, 3)?, after);
    Ok(())
}

#[test]
fn schema_conflict_does_not_publish_or_advance_and_cas_rebases_additions() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut a = Warehouse::open(tmp.path(), settings().spec, "a")?;
    let mut b = Warehouse::open(tmp.path(), settings().spec, "b")?;
    let mut left = item(1, 0);
    left["size"] = json!(23);
    let mut right = item(2, 0);
    right["color"] = json!("red");
    stage(&mut a, 0, vec![change(1, "c", left)])?;
    stage(&mut b, 0, vec![change(1, "c", right)])?;
    let published = a.commit_with(Default::default(), |phase, attempt| {
        if phase == Phase::BeforePublish && attempt == 0 {
            b.commit(Default::default())?;
        }
        Ok(())
    })?;
    assert_eq!(published.retries, 1);
    let cat = Catalog::open(tmp.path())?;
    let latest = cat.snapshot(None)?.unwrap();
    let rows = cat.scan(&latest, None)?.1;
    assert_eq!(rows[0].row["color"], "red");
    assert_eq!(rows[0].row["size"], Value::Null);
    assert_eq!(rows[1].row["size"], 23);
    assert_eq!(rows[1].row["color"], Value::Null);
    let mut bad = item(1, 0);
    bad["size"] = json!("large");
    stage(&mut a, 1, vec![change(2, "u", bad)])?;
    assert!(
        a.commit(Default::default())
            .unwrap_err()
            .to_string()
            .contains("size")
    );
    assert_eq!(cat.checkpoints()?["a"], 0);
    assert_eq!(cat.snapshot(None)?.unwrap().version, latest.version);
    let export = icepack_iceberg::export(tmp.path(), None)?;
    let metadata: Value =
        serde_json::from_slice(&fs::read(tmp.path().join("metadata/v2.metadata.json"))?)?;
    assert_eq!(export.snapshots, 2);
    assert_eq!(metadata["schemas"].as_array().unwrap().len(), 2);
    assert_eq!(
        metadata["schemas"][0]["identifier-field-ids"],
        metadata["schemas"][1]["identifier-field-ids"]
    );
    Ok(())
}

fn restart(root: &Path) -> Result<Warehouse> {
    Warehouse::open(root, settings().spec, "recovery")
}

#[test]
fn rejected_batches_leave_the_previous_window_intact() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut w = restart(tmp.path())?;
    assert!(Offset::new(-1).is_err());
    assert!(Batch::new(&[], Offset::new(1)?).is_err());
    stage(&mut w, 2, vec![change(2, "c", item(1, 1))])?;
    for offset in [1, 2] {
        assert!(stage(&mut w, offset, vec![change(3, "d", item(1, 1))]).is_err());
    }
    let mut wrong_key = change(3, "u", item(1, 1));
    wrong_key.keys.reverse();
    assert!(stage(&mut w, 3, vec![wrong_key]).is_err());
    w.commit(Default::default())?;
    let cat = Catalog::open(tmp.path())?;
    assert_eq!(w.durable_offset()?, 2);
    assert_eq!(cat.scan(&cat.snapshot(None)?.unwrap(), None)?.1.len(), 1);
    Ok(())
}

#[test]
fn interrupted_multi_partition_move_never_leaks_a_partial_snapshot() -> Result<()> {
    for stop in [
        Phase::AfterData,
        Phase::BeforePublish,
        Phase::AfterHead,
        Phase::BeforeCommit,
        Phase::AfterCommit,
    ] {
        let tmp = tempfile::tempdir()?;
        let mut w = restart(tmp.path())?;
        stage(
            &mut w,
            2,
            (0..3).map(|n| change(1, "c", item(n, n))).collect(),
        )?;
        w.commit(Default::default())?;
        let changes = || {
            let mut moved = item(0, 4);
            moved["extra"] = json!(true);
            vec![
                change(2, "u", moved),
                change(2, "d", item(1, 1)),
                change(2, "c", item(3, 5)),
            ]
        };
        stage(&mut w, 5, changes())?;
        let mut written = 0;
        let failure = w
            .commit_with(Default::default(), |phase, _| {
                written += usize::from(phase == Phase::AfterData);
                anyhow::ensure!(phase != stop || written < 2, "interruption");
                Ok(())
            })
            .unwrap_err();
        assert_eq!(failure.to_string(), "interruption");
        drop(w);
        let cat = Catalog::open(tmp.path())?;
        let committed = stop == Phase::AfterCommit;
        let current = cat.snapshot(None)?.unwrap();
        assert_eq!(current.version, if committed { 2 } else { 1 });
        assert_eq!(current.offset.get(), cat.checkpoints()?["recovery"]);
        assert_eq!(
            current.schema.columns.iter().any(|c| c.name == "extra"),
            committed
        );
        let days = |v| -> Result<Vec<_>> {
            let mut days: Vec<_> = cat
                .scan(&cat.snapshot(Some(v))?.unwrap(), None)?
                .1
                .iter()
                .map(Event::day)
                .collect();
            days.sort();
            Ok(days)
        };
        assert_eq!(days(1)?, [0, 1, 2]);
        let mut w = restart(tmp.path())?;
        if committed {
            assert_eq!(w.durable_offset()?, 5);
        } else {
            assert_eq!(w.durable_offset()?, 2);
            stage(&mut w, 5, changes())?;
            w.commit(Default::default())?;
        }
        assert_eq!(days(2)?, [2, 4, 5]);
        assert_eq!(cat.snapshot(None)?.unwrap().version, 2);
        assert_eq!(cat.checkpoints()?["recovery"], 5);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn incremental_snapshots_match_full_replay(
        changes in prop::collection::vec((0i32..6, -1i32..3, 0u64..10, 0usize..3, any::<bool>()), 10..23),
        interval in 4usize..8,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let mut model = BTreeMap::<i32, (u64, Option<Value>)>::new();
        let mut evolved = false;
        let mut pipe = Pipeline::open(tmp.path(), "random", settings()).unwrap();
        let cat = Catalog::open(tmp.path()).unwrap();
        for (n, &(id, day, lsn, kind, add)) in changes.iter().enumerate() {
            let op = ["c","u","d"][kind];
            let mut image = item(id, day);
            image["active"] = json!(n % 2 == 0);
            if add && kind != 2 {
                evolved = true;
                image["new"] = json!(n);
            }
            if kind == 2 {
                image = json!({"tenant":id % 2, "item\"code":format!("sku-{}",id / 2)});
            }
            if model.get(&id).is_none_or(|(seen, _)| lsn > *seen) {
                model.insert(id, (lsn, (kind != 2).then_some(image.clone())));
            }
            let event = change(lsn, op, image);
            pipe.push(Delivery {offset:n as i64, event}, |_| Ok(())).unwrap();
            if (n+1) % interval == 0 || n+1 == changes.len() {
                pipe.publish().unwrap();
                let snap = cat.snapshot(None).unwrap().unwrap();
                prop_assert_eq!(snap.offset.get(), n as i64);
                let mut expected = model.values().filter_map(|(_,r)| r.clone()).collect::<Vec<_>>();
                for row in &mut expected {
                    if evolved && row.get("new").is_none() {
                        row["new"] = Value::Null;
                    }
                }
                let mut actual = cat.scan(&snap, None).unwrap().1.into_iter().map(|e| json!(e.row)).collect::<Vec<_>>();
                actual.sort_by_key(Value::to_string);
                expected.sort_by_key(Value::to_string);
                prop_assert_eq!(actual, expected);
            }
        }
    }
}
