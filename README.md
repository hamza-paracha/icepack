# icepack

icepack is a single-node Rust pipeline that turns change data capture (CDC)
into queryable Parquet snapshots. It answers a question that matters for both
financial transactions and analytical tables: after late changes, deletes,
or a restart, which rows can a reader trust? icepack keeps the latest change
per key and publishes the resulting files and input checkpoint together.

## Quickstart

From the repository root, with Rust (CI uses 1.94.1), a C toolchain, and
Python 3 (including `venv`):

```sh
cargo build --locked
python3 -m venv .venv
.venv/bin/python -m pip install duckdb==1.5.6
.venv/bin/python scripts/check-transactions.py
```

The [transaction fixture](examples/transactions.ndjson) settles one pending
CAD journal entry, cancels another by deleting both legs, and then delivers
older updates for the cancelled entry. The script follows each committed
snapshot's manifests and queries only the referenced Parquet files in
DuckDB. The latest snapshot contains two settled entries and no cancelled
legs. The check ends with:

```text
Verified balanced entries and account order in 3 snapshots
Replay: skipped 12 events, published 0 snapshots
```

The demo reads NDJSON and needs no broker. For Kafka input, build with
`cargo build --locked --features kafka` and run
`target/debug/icepack kafka --help`. Kafka input reads an explicitly assigned
partition and accepts normalized CDC JSON or, with `--format debezium`,
Debezium Postgres envelopes (JSON without schemas, `REPLICA IDENTITY FULL`).

### Kafka smoke test

With Docker Compose, a C toolchain, CMake, Bash, and `jq`, run this from the repository root:

```sh
docker compose up -d --wait kafka
cargo build --locked --features kafka --bin icepack
ICEPACK_KAFKA_BROKERS=127.0.0.1:9092 \
ICEPACK_KAFKA_CONTAINER="$(docker compose ps -q kafka)" \
  bash scripts/check-kafka.sh target/debug/icepack
docker compose down
```

The smoke test publishes an insert and an update, runs the Kafka CLI twice,
and checks that the second process resumes at the next broker offset and
publishes the updated row. Use `127.0.0.1:9092` from the host or
`kafka:29092` from another Compose container. This single-node, plaintext
broker is for local testing.

## Architecture

```mermaid
flowchart TD
    Source["CDC: NDJSON, Kafka, or generator"] --> Arrow["Bounded Arrow batches"]
    Arrow --> Stage["SQLite staging: latest change per key"]
    Stage --> State["Check committed state and tombstones"]
    State --> Files["Write and sync Parquet and manifests"]
    Files --> Publish["SQLite transaction: publish snapshot, state, and offset"]
```

SQLite's write-ahead log (WAL) is its own journal, not a separate CDC log.
Readers use the published snapshot to find the current manifests; a Parquet
file on disk is not by itself part of a committed snapshot.

## Correctness guarantees

- **Idempotent replay.** On restart, transport offsets at or below the
  committed checkpoint are skipped. The transport offset tells the reader
  where to resume, not which source change wins.
- **Latest state per key.** For each `(shop_id, id)`, the greatest source
  sequence wins, ordered by source log file number, byte position, and event
  index. An equal sequence does not replace an existing change.
- **Deletes survive late updates.** A delete removes the live row but keeps
  its sequence as a tombstone. An older update cannot revive it, even after
  a restart.
- **Atomic snapshot publication.** The writer syncs Parquet files and
  manifests first. One SQLite transaction then publishes the new snapshot
  head, key state, and checkpoint. A crash before publication leaves the
  previous snapshot readable. If another writer advances the head first,
  the writer rechecks its changes against the new state before retrying.

The demo checks a separate, application-level invariant: each journal entry
has a debit and credit in the same currency that sum to zero, and account
sequences increase in source order. It uses the existing `id` field for the
shared entry ID and `note` for the per-account sequence. These checks are
not ledger rules enforced by the pipeline.

## Storage layout

- **Partitions and pruning.** The writer partitions rows by shop bucket and
  UTC day, then sorts by shop and ID within each partition. When a scan
  filters on shop, Parquet min/max statistics can rule out unrelated row
  groups before reading their rows.
- **Row groups and files.** The default row-group limit is 8,192 rows
  (`--row-group-rows`). The separate 128 MiB target (`--target-bytes`) is
  approximate and applies to a whole file, not a row group.
- **Encoding.** Snappy is the default codec; Zstd is available via
  `--compression zstd`. Dictionary encoding is enabled only for `status`,
  `currency`, and `op` when those columns are present.

## Local benchmarks

```sh
cargo run --locked --release -- bench --records 10000 --shops 8 --runs 6 --micro-batch-rows 500
```

The benchmark generates 10,000 unique rows for eight shops once, then writes
the same input using three layouts. All use one partition and Snappy:

- **One row per file:** the original small-file stress baseline.
- **500-row micro-batch:** an append-only writer flushes one Parquet file per
  500 records in arrival order (like a count-based Kafka consumer sink).
- **Compacted:** icepack stages the input, sorts by shop and ID, and publishes
  one copy-on-write snapshot.

Each run uses a fresh directory, rotates the order of the layouts, and scans
shop 0 immediately after the write without clearing the OS cache. Every scan
is checked against the expected rows. The write timing includes file syncs;
for icepack it also includes opening the catalog, staging, and publishing the
snapshot. The baselines do not maintain a catalog or durable checkpoints.
The benchmark does not include network I/O.

Measured over six runs on an Ubuntu 22.04 VM (4 vCPUs, Intel Xeon x86-64,
15 GiB RAM, ext4), using Rust 1.94.1 in release mode. Timings are median
[min–max]; file, byte, and row counts were identical across runs.

| Local measurement | One row per file | 500-row micro-batch | Compacted |
| --- | ---: | ---: | ---: |
| Write time (ms) | 3,535.0 [2,963.6–4,094.8] | 16.2 [10.6–19.4] | 77.8 [70.0–125.1] |
| Shop 0 scan time (ms) | 206.69 [188.59–259.44] | 4.92 [4.64–6.95] | 1.55 [1.44–1.78] |
| Data files written | 10,000 | 20 | 1 |
| Parquet data-file bytes on disk | 27,247,052 | 184,026 | 127,482 |
| Files opened for shop 0 | 1,250 | 20 | 1 |
| Parquet bytes requested for shop 0 | 3,229,196 | 180,866 | 102,478 |
| Rows returned for shop 0 | 1,250 | 1,250 | 1,250 |

![Parquet bytes on disk and requested by the shop 0 scan for all three layouts.](docs/layout-benchmark.svg)

Compared with the micro-batch writer, icepack took longer to write and
publish the snapshot, but used 30.7% fewer Parquet bytes on disk and requested
43.3% fewer bytes for the shop 0 scan. On-disk bytes exclude the catalog and
manifests; scan bytes count what the Parquet reader requested, not physical
disk I/O. For separate local timings of ingestion through publication and
file writing, run the [Criterion suite](benches/pipeline.rs):

```sh
cargo bench --locked --bench pipeline
```

## Benchmark against Debezium + Iceberg

[`bench/run.py`](bench/run.py) runs icepack and the Apache Iceberg Kafka
Connect sink against the same Kafka topic. Debezium captures 1,000,000 changes
(550,000 inserts, 370,000 updates, 80,000 deletes) from one Postgres table into
a single partition, 605 MB of JSON. Each consumer then catches up from offset
zero with a five-second commit interval, into a table partitioned by
`bucket(shop_id, 8)` and `day`. Both tables are compared with Postgres row for
row, and each consumer is then killed with `SIGKILL` during ingestion.

![Throughput, memory, CPU, file count, scan times and crash-test results for icepack and the Iceberg sink.](bench/results/summary.png)

| Median of three runs | icepack | Debezium + Iceberg sink |
| --- | ---: | ---: |
| Catch-up time (s) | 34.2 [34.0–35.5] | 37.7 [31.0–40.0] |
| Changes per second | 29,208 | 26,549 |
| CPU time (core-seconds) | 30.3 | 40.0 |
| Peak resident memory (MB) | 827 | 1,968 (1,046 idle) |
| Commits | 20 | 5 |
| Data files / delete files | 56 / 0 | 280 / 504 |
| Table bytes on disk | 11,876,654 | 19,154,860 |
| DuckDB full-table aggregate | 5.3 ms | 290.6 s |
| DuckDB one shop | 8.6 ms | 27.6 s |
| DuckDB one day by status | 5.3 ms | 45.5 s |
| Final rows equal to Postgres | 470,000 of 470,000 | 470,000 of 470,000 |

**Crash test.** The driver replays the topic itself to know the exact table
after every offset. It killed icepack eight times mid-ingest, at random points
between commits. After every kill the published table equalled the replay up
to the committed offset; files from the interrupted commit were left
unreferenced and never reached readers. After the final restart
`inspect --verify` passed and the table matched both an
uninterrupted run and Postgres. The Iceberg sink was killed three times and
also converged to exactly the Postgres rows, with no duplicate keys.

How to read these numbers:

- **Ingest speed is close to a tie here.** icepack rewrites the affected
  files on every commit, so its cost per commit grows with the table: a
  300,000-change run reached 46,264 changes/s, the 1,000,000-change run
  29,208. The sink appends and defers that work.
- **The scan gap is the deferred work.** The sink writes an equality-delete
  file for every update and delete and leaves merging to the reader. The
  table is measured as the sink left it, with no compaction job, read by
  DuckDB 1.5.6. A compacted Iceberg table would scan far faster; that was
  not measured. icepack tables need no compaction.
- **Memory** compares one icepack process with the whole Connect worker JVM,
  which idles at about 1 GB.
- **Scope.** One 4-vCPU, 16 GB VM, one partition, local disk, a Hadoop file
  catalog, page cache warm. icepack's Debezium input handles this table's
  schema only; the sink is general. Versions: Postgres 16, Kafka 3.9.2,
  Debezium 3.7.1, iceberg-kafka-connect 0.6.19 (Iceberg 1.5.2), Java 21.

To reproduce (Docker Compose and Python 3.10+; about 40 minutes, most of it
the Iceberg scans):

```sh
cargo build --locked --release --features kafka
python3 -m venv bench/work/venv
bench/work/venv/bin/pip install -r bench/requirements.txt
bench/work/venv/bin/python bench/run.py      # writes bench/results/results.json
bench/work/venv/bin/python bench/report.py   # renders bench/results/summary.png
```

`--changes 300000 --runs 1` gives a quick pass. Raw numbers, including every
kill, are in [`bench/results/results.json`](bench/results/results.json).

## Design boundaries

- **One source order.** Log coordinates must be comparable for a key. The
  demo uses a single source log, and the Kafka reader consumes one assigned
  partition. A multi-partition source would need a reliable per-key sequence
  (for example, offsets when a key never changes partitions) or a common log
  index. Offsets from different partitions are not a global sequence.
- **Write cost versus read cost.** Copy-on-write rewrites the live data in
  affected shop-bucket/day partitions, so a small change can rewrite many
  rows. Merge-on-read writes new rows and equality deletes instead; readers
  must combine them. Position deletes and deletion vectors are possible
  future work, not supported formats.
- **Local catalog, standard files.** The SQLite catalog is not an Iceberg
  table. A generic Parquet reader can read the data files referenced by a
  copy-on-write snapshot, as the DuckDB demo does. Globbing the warehouse can
  include historical files, and reading merge-on-read files directly does
  not apply their deletes.
- **Bounded input buffers, not zero-copy.** The ingestion budget covers the
  Arrow input buffers, not total process memory. Building Arrow batches
  copies row values into column builders.

## Repository map

| Path | Responsibility |
| --- | --- |
| [`src/`](src/) | CLI, pipeline orchestration, and the layout experiment |
| [`icepack-ingest`](crates/icepack-ingest/) and [`icepack-state`](crates/icepack-state/) | Input adapters, simulation, event schema, and source ordering |
| [`icepack-memory`](crates/icepack-memory/) | Arrow batch construction and input buffer budget |
| [`icepack-compact`](crates/icepack-compact/) | Parquet writing, metadata, and scan pruning |
| [`icepack-commit`](crates/icepack-commit/) | SQLite key state, manifests, and snapshot publication |
| [`bench/`](bench/) | Debezium + Iceberg comparison and crash harness |

## Testing

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --workspace --all-features
```

The all-features build includes Kafka and requires a C toolchain and CMake.
These are the checks behind the correctness guarantees:

| Claim | Check |
| --- | --- |
| Latest source sequence wins; a late update cannot resurrect a deleted key | [Convergence tests](tests/convergence.rs), in both write modes |
| A competing writer rechecks the published state; an abrupt exit preserves the previous head and offset | [Publication tests](tests/transactions.rs) |
| Restarting with identical NDJSON input does not publish another snapshot | [Replay smoke test](scripts/check-replay.sh) |
| Restarting Kafka input consumes from the next broker offset and publishes the updated row | [Kafka smoke test](scripts/check-kafka.sh), with a real broker in CI |
| Independent readers can query the published Parquet fixture and verify balanced journal entries | [DuckDB transaction check](scripts/check-transactions.py), on the copy-on-write fixture |

## License

[MIT](LICENSE)
