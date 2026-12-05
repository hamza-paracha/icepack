use anyhow::{Context, Result, ensure};
use icepack::{Pipeline, Settings};
use icepack_commit::{Catalog, Mode, Scan, Spec};
use icepack_compact::{Change, Content, Destination, Layout, write_files};
use icepack_ingest::{Delivery, Simulation};
use icepack_state::{Event, Op, Partition};
use serde::Serialize;
use serde_json::json;
use std::{
    fs,
    num::{NonZeroU16, NonZeroUsize},
    path::Path,
    time::Instant,
};

const DAY: i32 = 20_000;
const SHOP: i64 = 0;

#[derive(Serialize)]
struct Measurement {
    files: usize,
    bytes: u64,
    row_groups: usize,
    write_seconds: f64,
    scan_seconds: f64,
    scan: Scan,
}

fn measure_baseline(
    root: &Path,
    events: &[Event],
    batch_rows: usize,
    layout: Layout,
) -> Result<(Measurement, Vec<Event>)> {
    let start = Instant::now();
    let mut files = Vec::new();
    for (i, batch) in events.chunks(batch_rows).enumerate() {
        let object = i.to_string();
        fs::create_dir_all(root.join("objects").join(&object))?;
        files.extend(write_files(
            Destination {
                root,
                object: &object,
                partition: Partition {
                    bucket: 0,
                    day: DAY,
                },
                schema_version: 2,
                content: Content::Data,
            },
            layout,
            batch.iter().cloned().map(Ok),
        )?);
    }
    let write_seconds = start.elapsed().as_secs_f64();
    let start = Instant::now();
    let mut scan = Scan::default();
    let mut rows = Vec::new();
    for f in &files {
        if !f.may_contain(SHOP) {
            continue;
        }
        scan.files_opened += 1;
        scan.parquet_bytes_read += f.scan(&root.join(&f.path), SHOP, |c| {
            if let Change::Row(e) = c {
                scan.returned_ndjson_bytes += serde_json::to_vec(&e)?.len() + 1;
                rows.push(e);
            }
            Ok(())
        })?;
    }
    scan.live_rows = rows.len();
    scan.read_amplification = (scan.returned_ndjson_bytes > 0)
        .then(|| scan.parquet_bytes_read as f64 / scan.returned_ndjson_bytes as f64);
    let scan_seconds = start.elapsed().as_secs_f64();
    Ok((
        Measurement {
            files: files.len(),
            bytes: files.iter().map(|f| f.bytes).sum(),
            row_groups: files.iter().map(|f| f.row_groups).sum(),
            write_seconds,
            scan_seconds,
            scan,
        },
        rows,
    ))
}

fn measure_compacted(
    root: &Path,
    events: &[Event],
    settings: Settings,
) -> Result<(Measurement, Vec<Event>)> {
    let start = Instant::now();
    let mut p = Pipeline::open(root, "bench", settings)?;
    for (n, event) in events.iter().cloned().enumerate() {
        p.push(
            Delivery {
                offset: n as i64,
                event,
            },
            |_| Ok(()),
        )?;
    }
    p.finish()?;
    let write_seconds = start.elapsed().as_secs_f64();
    let cat = Catalog::open(root)?;
    let table = cat.inspect(None)?;
    let snapshot = table.snapshot.as_ref().context("no benchmark snapshot")?;
    let start = Instant::now();
    let (scan, rows) = cat.scan(snapshot, SHOP)?;
    let scan_seconds = start.elapsed().as_secs_f64();
    Ok((
        Measurement {
            files: table.data_files,
            bytes: table.bytes,
            row_groups: table.row_groups,
            write_seconds,
            scan_seconds,
            scan,
        },
        rows,
    ))
}

fn timing(samples: impl Iterator<Item = f64>) -> serde_json::Value {
    let mut samples: Vec<_> = samples.collect();
    samples.sort_by(f64::total_cmp);
    let middle = samples.len() / 2;
    let median = (samples[(samples.len() - 1) / 2] + samples[middle]) / 2.0;
    json!({"min": samples[0], "median": median, "max": samples[samples.len() - 1]})
}

fn summarize(samples: &[Measurement]) -> serde_json::Value {
    json!({
        "write_seconds": timing(samples.iter().map(|s| s.write_seconds)),
        "scan_seconds": timing(samples.iter().map(|s| s.scan_seconds)),
        "samples": samples,
    })
}

pub fn run(
    records: usize,
    shops: NonZeroU16,
    runs: u32,
    micro_batch_rows: NonZeroUsize,
) -> Result<()> {
    ensure!(
        (1..=100_000).contains(&records),
        "records must be between 1 and 100000"
    );
    let sim = Simulation {
        seed: 17,
        partition: 0,
        keys: 4096,
        window: 1,
        drift_at: 0,
    };
    let events = (0..records)
        .map(|n| {
            let mut e = sim.at(n as i64)?.event;
            e.shop_id = (n % usize::from(shops.get())) as i64;
            e.id = n as i64;
            e.op = Op::Insert;
            e.day = DAY;
            Ok(e)
        })
        .collect::<Result<Vec<_>>>()?;
    let expected: Vec<_> = events
        .iter()
        .filter(|e| e.shop_id == SHOP)
        .cloned()
        .collect();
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
    let mut measurements: [Vec<Measurement>; 3] = Default::default();
    for run in 0..runs as usize {
        for shift in 0..measurements.len() {
            let variant = (run + shift) % measurements.len();
            let work = tempfile::tempdir()?;
            let (sample, rows) = match variant {
                0 => measure_baseline(
                    work.path(),
                    &events,
                    records,
                    Layout {
                        target_bytes: 1,
                        group_rows: 1,
                        ..settings.layout
                    },
                )?,
                1 => measure_baseline(
                    work.path(),
                    &events,
                    micro_batch_rows.get(),
                    settings.layout,
                )?,
                _ => measure_compacted(work.path(), &events, settings)?,
            };
            ensure!(rows == expected, "layout comparison changed query results");
            measurements[variant].push(sample);
        }
    }
    super::print(json!({
        "workload":{"records":records,"shops":shops,"query_shop":SHOP,"codec":"snappy","partition_count":1,
            "batch_rows":settings.batch_rows,"target_bytes":settings.layout.target_bytes,"reorder_window":1,
            "micro_batch_rows":micro_batch_rows,"runs":runs,
            "arch":std::env::consts::ARCH,"os":std::env::consts::OS,"logical_cpus":std::thread::available_parallelism()?.get()},
        "baseline":summarize(&measurements[0]),
        "micro_batch":summarize(&measurements[1]),
        "compacted":summarize(&measurements[2]),
    }))
}
