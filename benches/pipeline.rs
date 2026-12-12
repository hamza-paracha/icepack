use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use icepack::{Pipeline, Settings};
use icepack_commit::{Mode, Spec};
use icepack_compact::{Content, Destination, Layout, write_files};
use icepack_ingest::Simulation;
use icepack_state::{Partition, Schema};
use std::{hint::black_box, num::NonZeroU16, time::Duration};

fn workload() -> Simulation {
    Simulation {
        seed: 17,
        partition: 0,
        keys: 1024,
        window: 97,
        drift_at: 1024,
    }
}

fn durable(c: &mut Criterion) {
    let mut group = c.benchmark_group("ingest-resolve-publish");
    group.throughput(Throughput::Elements(4096));
    for kib in [32, 1024] {
        group.bench_with_input(BenchmarkId::new("arrow-kib", kib), &kib, |b, &kib| {
            b.iter_batched(
                || tempfile::tempdir().unwrap(),
                |dir| {
                    let sim = workload();
                    let mut p = Pipeline::open(
                        dir.path(),
                        "bench",
                        Settings {
                            spec: Spec {
                                mode: Mode::CopyOnWrite,
                                buckets: NonZeroU16::MIN,
                            },
                            layout: Default::default(),
                            arrow_bytes: kib << 10,
                            batch_rows: 4096,
                            commit_every: 4096,
                        },
                    )
                    .unwrap();
                    for i in 0..4096 {
                        p.push(sim.at(i).unwrap(), |_| Ok(())).unwrap();
                    }
                    let metrics = p.finish().unwrap();
                    assert!(metrics.peak_arrow_batch_bytes <= kib << 10);
                    black_box(metrics);
                    dir
                },
                criterion::BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

fn layout(c: &mut Criterion) {
    let mut schema = Schema::default();
    for n in 0..128 {
        schema.observe(&workload().at(n).unwrap().event).unwrap();
    }
    let mut group = c.benchmark_group("layout");
    group.throughput(Throughput::Elements(128));
    for rows in [1, 128] {
        group.bench_function(BenchmarkId::new("file-rows", rows), |b| {
            b.iter_batched(
                || {
                    let d = tempfile::tempdir().unwrap();
                    std::fs::create_dir_all(d.path().join("objects/bench")).unwrap();
                    d
                },
                |d| {
                    let files = write_files(
                        Destination {
                            root: d.path(),
                            object: "bench",
                            partition: Partition::new(0, 20000, NonZeroU16::MIN).unwrap(),
                            schema: &schema,
                            content: Content::Data,
                        },
                        Layout {
                            group_rows: rows,
                            target_bytes: if rows == 1 { 1 } else { 128 << 20 },
                            ..Default::default()
                        },
                        (0..128).map(|n| workload().at(n).map(|d| d.event)),
                    )
                    .unwrap();
                    assert_eq!(files.len(), 128 / rows);
                    d
                },
                criterion::BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

criterion_group! { name=benches; config=Criterion::default().sample_size(10).warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3)); targets=durable, layout }
criterion_main!(benches);
