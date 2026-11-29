use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Spec};
use icepack_compact::{Codec, Layout};
use icepack_ingest::{Delivery, Simulation};
use icepack_state::{Event, Op};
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
    e.shop_id = e.id % 2;
    e.day += (n / 8) as i32;
    e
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
            let slot=expected.entry((e.shop_id,e.id)).or_insert_with(||e.clone());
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
        prop_assert_eq!(s.offset,delivery.len() as i64-1);
        cat.verify(&s).unwrap();
        for shop in [0,1] {
            let (_,found)=cat.scan(&s,shop).unwrap();
            let want:Vec<_>=expected.values().filter(|e|e.shop_id==shop && e.op!=Op::Delete).cloned().collect();
            prop_assert_eq!(found,want);
        }
    }
}
