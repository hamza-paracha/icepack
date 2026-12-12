//! Fault injection at every step of a commit: Parquet data, metadata, and the
//! catalog transaction that publishes the snapshot together with the offset.

use icepack_commit::{Catalog, Mode, Phase, Spec, Warehouse, orphans};
use icepack_compact::{Codec, Layout};
use icepack_ingest::Simulation;
use icepack_memory::{Batch, Prepared};
use icepack_state::{Decision, Event, Offset, Op, Seq, resolve};
use std::{collections::BTreeMap, num::NonZeroU16, path::Path};

const PHASES: [Phase; 6] = [
    Phase::AfterData,
    Phase::AfterFiles,
    Phase::BeforePublish,
    Phase::AfterHead,
    Phase::BeforeCommit,
    Phase::AfterCommit,
];
const STREAM: &str = "faults";
const SHOPS: i64 = 16;
const EVENTS: i64 = 600;
const BATCH: i64 = 100;
const FAULTY: i64 = 2;

fn sim() -> Simulation {
    Simulation {
        seed: 7,
        partition: 0,
        keys: 96,
        window: 16,
        drift_at: 300,
    }
}

fn event(offset: i64) -> Event {
    let mut e = sim().at(offset).unwrap().event;
    e.row.insert(
        "shop_id".into(),
        (e.row["id"].as_i64().unwrap() % SHOPS).into(),
    );
    e
}

fn layout() -> Layout {
    Layout {
        codec: Codec::Snappy,
        target_bytes: 4096,
        group_rows: 16,
    }
}

fn open(root: &Path, mode: Mode) -> Warehouse {
    let spec = Spec {
        mode,
        buckets: NonZeroU16::new(4).unwrap(),
    };
    Warehouse::open(root, spec, STREAM).unwrap()
}

/// Stages offsets `from..to` as one batch.
fn stage(w: &mut Warehouse, from: i64, to: i64) {
    let rows: Vec<_> = (from..to)
        .map(|n| Prepared::new(event(n)).unwrap())
        .collect();
    w.stage(Batch::new(&rows, Offset::new(to - 1).unwrap()).unwrap())
        .unwrap();
}

fn key(e: &Event) -> (i64, i64) {
    (
        e.row["shop_id"].as_i64().unwrap(),
        e.row["id"].as_i64().unwrap(),
    )
}

/// The table a reader must see once offsets `0..=last` are applied.
fn expected(last: i64) -> BTreeMap<(i64, i64), Event> {
    let mut seen: BTreeMap<(i64, i64), Seq> = BTreeMap::new();
    let mut live = BTreeMap::new();
    for n in 0..=last {
        let e = event(n);
        let key = key(&e);
        if resolve(seen.get(&key).copied(), e.seq) != Decision::Apply {
            continue;
        }
        seen.insert(key, e.seq);
        if e.op == Op::Delete {
            live.remove(&key);
        } else {
            live.insert(key, e);
        }
    }
    live
}

/// The published table, read from Parquet through the latest snapshot.
fn published(root: &Path) -> (i64, BTreeMap<(i64, i64), Event>) {
    let cat = Catalog::open(root).unwrap();
    let offset = cat
        .checkpoints()
        .unwrap()
        .get(STREAM)
        .copied()
        .unwrap_or(-1);
    let mut rows = BTreeMap::new();
    if let Some(s) = cat.snapshot(None).unwrap() {
        assert_eq!(s.offset.get(), offset, "snapshot and offset disagree");
        cat.verify(&s).unwrap();
        for e in cat.scan(&s, None).unwrap().1 {
            assert!(rows.insert(key(&e), e).is_none(), "duplicate key");
        }
    }
    (offset, rows)
}

fn assert_consistent(root: &Path) -> i64 {
    let (offset, rows) = published(root);
    assert_eq!(
        rows,
        expected(offset),
        "table differs from replay at {offset}"
    );
    offset
}

/// Commits batches `0..FAULTY`, cleanly, then runs batch `FAULTY` with `fault`.
fn prefix(root: &Path, mode: Mode) -> Warehouse {
    let mut w = open(root, mode);
    for b in 0..FAULTY {
        stage(&mut w, b * BATCH, (b + 1) * BATCH);
        w.commit(layout()).unwrap();
    }
    stage(&mut w, FAULTY * BATCH, (FAULTY + 1) * BATCH);
    w
}

/// Restarts from the durable offset, as the CLI does, and finishes the input.
fn recover(root: &Path, mode: Mode) {
    let mut w = open(root, mode);
    let mut next = w.durable_offset().unwrap() + 1;
    while next < EVENTS {
        let end = (next + BATCH).min(EVENTS);
        stage(&mut w, next, end);
        w.commit(layout()).unwrap();
        next = end;
    }
    drop(w);
    assert_eq!(assert_consistent(root), EVENTS - 1);
    assert!(orphans(root, true).unwrap().len() <= 1);
    assert!(orphans(root, false).unwrap().is_empty());
}

fn before() -> i64 {
    FAULTY * BATCH - 1
}
fn after() -> i64 {
    (FAULTY + 1) * BATCH - 1
}

#[test]
fn writer_killed_at_each_commit_step_leaves_a_table_equal_to_replay() {
    const ROOT: &str = "ICEPACK_FAULT_ROOT";
    const AT: &str = "ICEPACK_FAULT_PHASE";
    const MODE: &str = "ICEPACK_FAULT_MODE";
    if let Ok(path) = std::env::var(ROOT) {
        let mode = if std::env::var(MODE).unwrap() == "mor" {
            Mode::MergeOnRead
        } else {
            Mode::CopyOnWrite
        };
        let target = std::env::var(AT).unwrap();
        let mut w = prefix(Path::new(&path), mode);
        w.commit_with(layout(), |phase, _| {
            if format!("{phase:?}") == target {
                // No destructors, no connection shutdown, no rollback.
                std::process::exit(73);
            }
            Ok(())
        })
        .unwrap();
        panic!("fault point not reached");
    }
    for (mode, label) in [(Mode::CopyOnWrite, "cow"), (Mode::MergeOnRead, "mor")] {
        for phase in PHASES {
            let tmp = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "writer_killed_at_each_commit_step_leaves_a_table_equal_to_replay",
                ])
                .env(ROOT, tmp.path())
                .env(AT, format!("{phase:?}"))
                .env(MODE, label)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(73), "{label} {phase:?}");
            let offset = assert_consistent(tmp.path());
            let committed = phase == Phase::AfterCommit;
            assert_eq!(offset, if committed { after() } else { before() });
            assert_eq!(
                orphans(tmp.path(), false).unwrap().len(),
                usize::from(!committed)
            );
            recover(tmp.path(), mode);
        }
    }
}

#[test]
fn failed_or_unacknowledged_commit_can_be_retried_in_process() {
    for mode in [Mode::CopyOnWrite, Mode::MergeOnRead] {
        for phase in PHASES {
            let tmp = tempfile::tempdir().unwrap();
            let mut w = prefix(tmp.path(), mode);
            let err = w
                .commit_with(layout(), |p, _| {
                    anyhow::ensure!(p != phase, "injected fault");
                    Ok(())
                })
                .unwrap_err();
            assert_eq!(err.to_string(), "injected fault");
            let committed = phase == Phase::AfterCommit;
            assert_eq!(
                assert_consistent(tmp.path()),
                if committed { after() } else { before() }
            );
            // Same writer, same staged batch: a lost acknowledgement must not
            // publish the batch twice, and a real failure must publish it once.
            let retry = w.commit(layout()).unwrap();
            assert_eq!(retry.advanced, !committed, "{mode:?} {phase:?}");
            assert_eq!(assert_consistent(tmp.path()), after());
            drop(w);
            recover(tmp.path(), mode);
        }
    }
}

#[test]
fn failed_or_unacknowledged_commit_recovers_after_restart() {
    for mode in [Mode::CopyOnWrite, Mode::MergeOnRead] {
        for phase in PHASES {
            let tmp = tempfile::tempdir().unwrap();
            let mut w = prefix(tmp.path(), mode);
            w.commit_with(layout(), |p, _| {
                anyhow::ensure!(p != phase, "injected fault");
                Ok(())
            })
            .unwrap_err();
            drop(w);
            let committed = phase == Phase::AfterCommit;
            assert_eq!(
                assert_consistent(tmp.path()),
                if committed { after() } else { before() }
            );
            recover(tmp.path(), mode);
        }
    }
}
