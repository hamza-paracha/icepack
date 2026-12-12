use icepack_commit::{Catalog, Mode, Phase, Spec, Warehouse, orphans};
use icepack_ingest::Simulation;
use icepack_memory::{Batch, Prepared};
use icepack_state::{Offset, Op};
use serde_json::json;
use std::{num::NonZeroU16, path::Path};

#[test]
fn simultaneous_first_writers_bootstrap_and_publish_without_lost_offsets() {
    let root = tempfile::tempdir().unwrap();
    let start = std::sync::Barrier::new(6);
    std::thread::scope(|s| {
        for id in 0..6 {
            let (start, path) = (&start, root.path());
            s.spawn(move || {
                start.wait();
                let mut w = writer(path, &id.to_string());
                stage(&mut w, id, id, Op::Update);
                w.commit(Default::default()).unwrap();
            });
        }
    });
    let cat = Catalog::open(root.path()).unwrap();
    assert_eq!(cat.checkpoints().unwrap().len(), 6);
    let latest = cat.snapshot(None).unwrap().unwrap();
    assert_eq!(latest.version, 6);
    assert_eq!(cat.scan(&latest, 0).unwrap().1[0].seq.pos, 5);
}

fn writer(root: &Path, id: &str) -> Warehouse {
    Warehouse::open(
        root,
        Spec {
            mode: Mode::CopyOnWrite,
            buckets: NonZeroU16::MIN,
        },
        id,
    )
    .unwrap()
}

fn stage(w: &mut Warehouse, offset: i64, pos: i64, op: Op) {
    let mut e = Simulation {
        seed: 1,
        partition: 0,
        keys: 1,
        window: 1,
        drift_at: 0,
    }
    .at(0)
    .unwrap()
    .event;
    e.seq.pos = pos;
    e.op = op;
    w.stage(Batch::new(&[Prepared::new(e).unwrap()], Offset::new(offset).unwrap()).unwrap())
        .unwrap();
}

#[test]
fn cas_rechecks_against_a_competing_tombstone() {
    let d = tempfile::tempdir().unwrap();
    let mut a = writer(d.path(), "a");
    let mut b = writer(d.path(), "b");
    stage(&mut a, 0, 1, Op::Insert);
    a.commit(Default::default()).unwrap();
    stage(&mut a, 1, 2, Op::Update);
    stage(&mut b, 7, 3, Op::Delete);
    let cat = Catalog::open(d.path()).unwrap();
    let r = a
        .commit_with(Default::default(), |phase, attempt| {
            if phase == Phase::BeforePublish && attempt == 0 {
                assert_eq!(cat.snapshot(None)?.unwrap().version, 1);
                b.commit(Default::default())?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!((r.version, r.retries, r.applied), (3, 1, 0));
    let old = cat.snapshot(Some(1)).unwrap().unwrap();
    assert_eq!(cat.scan(&old, 0).unwrap().1.len(), 1);
    assert!(
        cat.scan(&cat.snapshot(None).unwrap().unwrap(), 0)
            .unwrap()
            .1
            .is_empty()
    );
    assert_eq!(
        cat.checkpoints().unwrap().into_values().collect::<Vec<_>>(),
        [1, 7]
    );
    assert!(orphans(d.path(), false).is_err());
    drop((a, b));
    let unused = orphans(d.path(), false).unwrap();
    assert_eq!(unused.len(), 1);
    assert_eq!(unused, orphans(d.path(), true).unwrap());
    assert!(orphans(d.path(), false).unwrap().is_empty());
    assert_eq!(cat.verify(&old).unwrap(), 1);
}

#[test]
fn replay_racing_a_longer_prefix_does_not_regress_checkpoint() {
    let d = tempfile::tempdir().unwrap();
    let mut short = writer(d.path(), "same");
    let mut long = writer(d.path(), "same");
    stage(&mut short, 1, 1, Op::Insert);
    stage(&mut long, 8, 9, Op::Update);
    let r = short
        .commit_with(Default::default(), |phase, n| {
            if phase == Phase::BeforePublish && n == 0 {
                long.commit(Default::default())?;
            }
            Ok(())
        })
        .unwrap();
    assert!(!r.advanced);
    assert_eq!(short.durable_offset().unwrap(), 8);
}

#[test]
fn abrupt_exit_leaves_the_last_snapshot_and_cursor_intact() {
    const ROOT: &str = "ICEPACK_CRASH_TEST_ROOT";
    const AT: &str = "ICEPACK_CRASH_TEST_PHASE";
    if let Ok(path) = std::env::var(ROOT) {
        let mut w = writer(Path::new(&path), "p");
        stage(&mut w, 1, 8, Op::Delete);
        w.commit_with(Default::default(), |phase, _| {
            if format!("{phase:?}") == std::env::var(AT).unwrap() {
                // Skip Rust destructors and connection shutdown.
                std::process::exit(73);
            }
            Ok(())
        })
        .unwrap();
        panic!("crash point not reached");
    }
    for phase in [Phase::AfterFiles, Phase::BeforePublish] {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut w = writer(tmp.path(), "p");
            stage(&mut w, 0, 1, Op::Insert);
            w.commit(Default::default()).unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "abrupt_exit_leaves_the_last_snapshot_and_cursor_intact",
            ])
            .env(ROOT, tmp.path())
            .env(AT, format!("{phase:?}"))
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let cat = Catalog::open(tmp.path()).unwrap();
        assert_eq!(cat.checkpoints().unwrap()["p"], 0);
        let s = cat.snapshot(None).unwrap().unwrap();
        assert_eq!(s.version, 1);
        assert_eq!(cat.scan(&s, 0).unwrap().1.len(), 1);
        assert_eq!(orphans(tmp.path(), true).unwrap().len(), 1);
        let mut w = writer(tmp.path(), "p");
        stage(&mut w, 1, 8, Op::Delete);
        w.commit(Default::default()).unwrap();
        assert!(
            cat.scan(&cat.snapshot(None).unwrap().unwrap(), 0)
                .unwrap()
                .1
                .is_empty()
        );
    }
}

fn payment(id: i64, pos: i64, op: Op, day: i32, version: u8) -> icepack_state::Event {
    icepack_state::Event {
        seq: icepack_state::Seq {
            file: 0,
            pos,
            index: 0,
        },
        op,
        version,
        keys: vec!["shop_id".into(), "id".into()],
        row: serde_json::from_value(json!({
            "shop_id":id % 3, "id":id, "day":day, "amount":id * 7,
            "note":(version == 2).then(|| format!("note {id}")),
        }))
        .unwrap(),
    }
}

fn commit_events(w: &mut Warehouse, offset: i64, events: &[icepack_state::Event]) {
    let rows: Vec<_> = events
        .iter()
        .cloned()
        .map(|e| Prepared::new(e).unwrap())
        .collect();
    w.stage(Batch::new(&rows, Offset::new(offset).unwrap()).unwrap())
        .unwrap();
    w.commit(Default::default()).unwrap();
}

#[test]
fn copy_on_write_keeps_unchanged_rows_across_schema_versions_and_partition_moves() {
    let d = tempfile::tempdir().unwrap();
    let mut w = Warehouse::open(
        d.path(),
        Spec {
            mode: Mode::CopyOnWrite,
            buckets: NonZeroU16::new(4).unwrap(),
        },
        "s",
    )
    .unwrap();
    let mut expected = std::collections::BTreeMap::new();
    let first: Vec<_> = (0..300)
        .map(|id| payment(id, id, Op::Insert, (id % 3) as i32, 1))
        .collect();
    commit_events(&mut w, 0, &first);
    for e in &first {
        expected.insert(e.key().unwrap(), e.clone());
    }
    // Updates that move rows to another day, deletes, and inserts, written
    // with the wider schema while the old files still use the narrow one.
    let mut second: Vec<_> = (0..60)
        .map(|id| payment(id, 1000 + id, Op::Update, 5, 2))
        .collect();
    second.extend((60..80).map(|id| payment(id, 1000 + id, Op::Delete, (id % 3) as i32, 2)));
    second.extend((300..320).map(|id| payment(id, 1000 + id, Op::Insert, 1, 2)));
    commit_events(&mut w, 1, &second);
    for e in &second {
        if e.op == Op::Delete {
            expected.remove(&e.key().unwrap());
        } else {
            expected.insert(e.key().unwrap(), e.clone());
        }
    }
    let cat = Catalog::open(d.path()).unwrap();
    let latest = cat.snapshot(None).unwrap().unwrap();
    let mut found = std::collections::BTreeMap::new();
    for shop in 0..3 {
        for e in cat.scan(&latest, shop).unwrap().1 {
            found.insert(e.key().unwrap(), e);
        }
    }
    assert_eq!(found, expected);
    cat.verify(&latest).unwrap();
}

#[test]
fn catalog_does_not_persist_row_payloads() {
    let d = tempfile::tempdir().unwrap();
    let mut w = writer(d.path(), "s");
    stage(&mut w, 0, 1, Op::Insert);
    w.commit(Default::default()).unwrap();
    drop(w);
    let mut w = writer(d.path(), "s");
    stage(&mut w, 1, 2, Op::Update);
    w.commit(Default::default()).unwrap();
    let db = rusqlite::Connection::open(d.path().join("catalog.sqlite")).unwrap();
    let columns: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('state') WHERE name='payload'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(columns, 0);
    let cat = Catalog::open(d.path()).unwrap();
    let latest = cat.snapshot(None).unwrap().unwrap();
    assert_eq!(cat.scan(&latest, 0).unwrap().1[0].seq.pos, 2);
}

#[test]
fn v1_state_is_rejected_without_changing_rows() {
    let d = tempfile::tempdir().unwrap();
    let db = rusqlite::Connection::open(d.path().join("catalog.sqlite")).unwrap();
    db.execute_batch(
        "CREATE TABLE state(shop INTEGER, id INTEGER, payload TEXT);
                      INSERT INTO state VALUES (1,2,'original')",
    )
    .unwrap();
    let spec = Spec {
        mode: Mode::CopyOnWrite,
        buckets: NonZeroU16::MIN,
    };
    let error = Warehouse::open(d.path(), spec, "s").err().unwrap();
    assert!(error.to_string().contains("v1 warehouse"));
    let value: String = db
        .query_row("SELECT payload FROM state WHERE shop=1 AND id=2", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(value, "original");
}
