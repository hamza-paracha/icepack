use anyhow::{Result, ensure};
use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Scan, Spec};
use icepack_compact::{Change, Content, Destination, Layout, write_files};
use icepack_ingest::{Delivery, Simulation};
use icepack_state::{Op, Partition};
use serde_json::json;
use std::{fs, num::NonZeroU16, time::Instant};

pub fn run(records: usize, shops: NonZeroU16) -> Result<()> {
    ensure!(
        (1..=100_000).contains(&records),
        "records must be between 1 and 100000"
    );
    let work = tempfile::tempdir()?;
    let root = work.path();
    fs::create_dir_all(root.join("objects/baseline"))?;
    let sim = Simulation {
        seed: 17,
        partition: 0,
        keys: 4096,
        window: 1,
        drift_at: 0,
    };
    let event = |n: usize| -> Result<_> {
        let mut e = sim.at(n as i64)?.event;
        e.shop_id = (n % usize::from(shops.get())) as i64;
        e.id = n as i64;
        e.op = Op::Insert;
        e.day = 20_000;
        Ok(e)
    };
    let before = Instant::now();
    let naive = write_files(
        Destination {
            root,
            object: "baseline",
            partition: Partition {
                bucket: 0,
                day: 20_000,
            },
            schema_version: 2,
            content: Content::Data,
        },
        Layout {
            target_bytes: 1,
            group_rows: 1,
            ..Default::default()
        },
        (0..records).map(event),
    )?;
    let naive_seconds = before.elapsed().as_secs_f64();
    let mut scan = Scan::default();
    let mut baseline_rows = Vec::new();
    for f in &naive {
        if !f.may_contain(0) {
            continue;
        }
        scan.files_opened += 1;
        scan.parquet_bytes_read += f.scan(&root.join(&f.path), 0, |c| {
            if let Change::Row(e) = c {
                scan.returned_ndjson_bytes += serde_json::to_vec(&e)?.len() + 1;
                baseline_rows.push(e);
            }
            Ok(())
        })?;
    }
    scan.live_rows = baseline_rows.len();
    scan.read_amplification =
        Some(scan.parquet_bytes_read as f64 / scan.returned_ndjson_bytes as f64);

    let settings = Settings {
        spec: Spec {
            buckets: NonZeroU16::MIN,
            mode: Mode::CopyOnWrite,
        },
        layout: Layout::default(),
        arrow_bytes: 128 << 10,
        batch_rows: 4096,
        commit_every: records,
    };
    let mut p = Pipeline::open(root, "bench", settings)?;
    for n in 0..records {
        p.push(
            Delivery {
                offset: n as i64,
                event: event(n)?,
            },
            |_| Ok(()),
        )?;
    }
    let metrics = p.finish()?;
    let cat = Catalog::open(root)?;
    let table = cat.inspect(None)?;
    let (after, rows) = cat.scan(table.snapshot.as_ref().unwrap(), 0)?;
    ensure!(
        baseline_rows == rows,
        "layout comparison changed query results"
    );
    super::print(json!({
        "workload":{"records":records,"shops":shops,"query_shop":0,"codec":"snappy","partition_count":1,
            "batch_rows":settings.batch_rows,"target_bytes":settings.layout.target_bytes,"reorder_window":1,
            "arch":std::env::consts::ARCH,"os":std::env::consts::OS,"logical_cpus":std::thread::available_parallelism()?.get()},
        "baseline":{"files":naive.len(),"bytes":naive.iter().map(|f|f.bytes).sum::<u64>(),
            "row_groups":naive.iter().map(|f|f.row_groups).sum::<usize>(),"write_seconds":naive_seconds,"scan":scan},
        "compacted":{"files":table.data_files,"bytes":table.bytes,"row_groups":table.row_groups,"pipeline":metrics,"scan":after},
        "file_reduction_ratio":naive.len() as f64/table.data_files as f64
    }))
}
