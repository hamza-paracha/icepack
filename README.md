# icepack

icepack turns a stream of database inserts, updates, and deletes into Parquet
snapshots. Instead of writing a file for every change, it groups changes by key
and writes the rows together. It's written in Rust and runs on a local filesystem.
Input can come from Kafka, an NDJSON file, or the built-in simulator.

## Try a restart

From the repository root, with Rust (CI uses 1.94.1), Bash, and `jq` installed:

```sh
cargo build --locked
bash scripts/check-replay.sh
```

The [replay demo](scripts/check-replay.sh) generates 1,024 changes, imports them
in batches of 256, then starts a fresh process and gives it the same file.
No Kafka broker is needed.

| Run | New deliveries | Skipped on replay | Snapshots committed | Last input offset |
| --- | ---: | ---: | ---: | ---: |
| First import | 1,024 | 0 | 4 | 1,023 |
| After restart | 0 | 1,024 | 0 | 1,023 |

## What gets committed?

The **input offset** says where to resume reading. The **binlog position** says
which change wins. If a delete at position 120 arrives before an update at
position 118 in the same log file, the row stays deleted. icepack keeps the
delete's position even though there is no live row. It compares
`(log_file, log_pos, event_index)` for each `(shop_id, id)`, not arrival time.

Incoming rows fill a bounded Arrow batch. When it fills, ingestion pauses while
icepack stages the changes in SQLite. By default, the writer rewrites only the
affected shop-bucket/day partitions, sorts rows by shop and ID, and writes
Snappy-compressed Parquet. The Arrow budget limits ingestion buffers, not the
whole process.

The writer syncs the files and manifests to disk **before** publishing them.
One SQLite transaction advances the snapshot pointer, key state, and input
offset together. If the process dies before that transaction commits, readers
still see the previous snapshot and the source can replay the missing changes.
The [transaction tests](tests/transactions.rs) exercise both crashes and
competing writers.

The files are standard Parquet. The catalog and JSON manifests are local to
icepack: they model Iceberg's snapshot approach but **do not form an Apache
Iceberg table**.

## What difference does batching make?

```sh
cargo run --locked --release -- bench --records 10000 --shops 8
```

This writes the same 10,000 distinct rows twice, using one partition and Snappy
for both layouts. It then reads shop 0 and checks that both reads return the
same 1,250 rows.

| Measured locally | One row per file | Compacted |
| --- | ---: | ---: |
| Data files written | 10,000 | 1 |
| Files opened for shop 0 | 1,250 | 1 |
| Parquet bytes requested for shop 0 | 3,242,946 | 102,500 |

These are bytes requested by the Parquet reader, not elapsed query time.
For a different workload, `target/debug/icepack simulate --help` lists the reorder window,
batch size, and file-size settings. To read from a Kafka partition, build with
`cargo build --locked --features kafka` and run `target/debug/icepack kafka --help`.
