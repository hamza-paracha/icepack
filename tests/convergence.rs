use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Spec};
use icepack_compact::{Codec, Layout};
use icepack_ingest::{Delivery, Simulation};
use icepack_state::{Event, Op, Seq};
use proptest::prelude::*;
use std::collections::BTreeMap;

fn settings(mode: Mode, interval: usize) -> Settings {
    Settings {
        spec: Spec {
            mode,
            buckets: 2.try_into().unwrap(),
        },
        layout: Layout {
            group_rows: 3,
            target_bytes: 4096,
            codec: Codec::Zstd,
        },
        arrow_bytes: 10240,
        batch_rows: 64,
        commit_every: interval,
    }
}

fn event(n: u8) -> Event {
    let sim = Simulation {
        seed: 19,
        partition: 0,
        keys: 8,
        window: 1,
        drift_at: 12,
    };
    let mut e = sim.at(i64::from(n)).unwrap().event;
    e.row
        .insert("shop_id".into(), (e.row["id"].as_i64().unwrap() % 2).into());
    e.row
        .insert("day".into(), (e.day() + (n / 8) as i32).into());
    e
}

#[test]
fn latest_update_and_delete_survive_reordered_delivery_and_restart() {
    let change = |pos, op, amount| Event {
        seq: Seq {
            file: 0,
            pos,
            index: 0,
        },
        op,
        version: 1,
        keys: vec!["shop_id".into(), "id".into()],
        row: BTreeMap::from([
            ("shop_id".into(), 1.into()),
            ("id".into(), 7.into()),
            ("day".into(), 20000.into()),
            ("amount".into(), serde_json::json!(amount)),
        ]),
    };
    let latest = change(30, Op::Update, 300);
    let delete = change(50, Op::Delete, 0);
    let push = |p: &mut Pipeline, offset, event| {
        p.push(Delivery { offset, event }, |_| Ok(())).unwrap();
    };

    for mode in [Mode::CopyOnWrite, Mode::MergeOnRead] {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = Settings {
            batch_rows: 2,
            ..settings(mode, 4)
        };
        let mut p = Pipeline::open(tmp.path(), "p0", cfg).unwrap();
        push(&mut p, 0, change(10, Op::Insert, 100));
        push(&mut p, 1, latest.clone());
        push(&mut p, 2, change(20, Op::Update, 200));
        push(&mut p, 3, latest.clone());

        let cat = Catalog::open(tmp.path()).unwrap();
        let updated = cat.snapshot(None).unwrap().unwrap();
        assert_eq!(
            cat.scan(&updated, 1).unwrap().1,
            std::slice::from_ref(&latest)
        );

        push(&mut p, 4, delete.clone());
        let metrics = p.finish().unwrap();
        assert_eq!(metrics.duplicate_in_window, 1);
        assert_eq!(metrics.stale_in_window, 1);
        assert_eq!(metrics.applied_keys, 2);
        let deleted = cat.snapshot(None).unwrap().unwrap();
        assert!(cat.scan(&deleted, 1).unwrap().1.is_empty());

        let mut resumed = Pipeline::open(tmp.path(), "p0", cfg).unwrap();
        push(&mut resumed, 4, delete.clone());
        push(&mut resumed, 5, change(40, Op::Update, 400));
        let metrics = resumed.finish().unwrap();
        assert_eq!(metrics.skipped_replay, 1);
        assert_eq!(metrics.received, 1);
        assert_eq!(metrics.applied_keys, 0);
        let current = cat.snapshot(None).unwrap().unwrap();
        assert_eq!(current.offset.get(), 5);
        assert!(cat.scan(&current, 1).unwrap().1.is_empty());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(20))]
    #[test]
    fn parquet_views_converge_to_source_order(
        delivery in prop::collection::vec(0u8..48, 8..40), interval in 2usize..10,
        mor in any::<bool>(), split in 1usize..8
    ) {
        let tmp=tempfile::tempdir().unwrap();
        let cfg=settings(if mor {Mode::MergeOnRead} else {Mode::CopyOnWrite},interval);
        let mut expected=BTreeMap::new();
        for &n in &delivery {
            let e=event(n);
            let slot=expected.entry(e.key().unwrap()).or_insert_with(||e.clone());
            if slot.seq<e.seq { *slot=e; }
        }
        // Reopen midway and replay the full prefix, including prior deletes.
        for end in [split,delivery.len()] {
            let mut p=Pipeline::open(tmp.path(),"p0",cfg).unwrap();
            for (n,&v) in delivery[..end].iter().enumerate() {
                p.push(Delivery{offset:n as i64,event:event(v)}, |_|Ok(())).unwrap();
            }
            let m=p.finish().unwrap();
            prop_assert!(m.peak_arrow_batch_bytes<=cfg.arrow_bytes);
        }
        let cat=Catalog::open(tmp.path()).unwrap();
        let s=cat.snapshot(None).unwrap().unwrap();
        prop_assert_eq!(s.offset.get(),delivery.len() as i64-1);
        cat.verify(&s).unwrap();
        for shop in [0,1] {
            let (_,found)=cat.scan(&s,shop).unwrap();
            let want:Vec<_>=expected.values().filter(|e|e.row["shop_id"]==shop && e.op!=Op::Delete).cloned().collect();
            prop_assert_eq!(found,want);
        }
    }
}
