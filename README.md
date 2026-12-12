# icepack

icepack is a small Rust pipeline that turns a stream of database changes
(CDC) into Parquet tables you can query. It keeps the latest change for each
key and publishes the data files and the input position together, so after a
late update, a delete, or a crash, a reader always sees a table it can trust.

> This is a personal project. It is not affiliated with my employer in any
> way. I started it at the beginning of my job to strengthen my own
> understanding of how change data ends up in analytical tables.

## How it got here

The first version did one thing: read changes, compact them, and survive a
restart without publishing a row twice. As I learned more, I kept changing
it:

- A transactions demo, checked from outside with DuckDB, because "the tests
  pass" is weaker than "another engine reads the same answer".
- Kafka input, tested against a real broker in CI.
- A layout benchmark, to see what small files actually cost a reader.
- Debezium input, a head-to-head run against Debezium + Apache Iceberg, and a
  test that kills the writer in the middle of a batch.

What is here now is the result. It runs on one node and stays small on
purpose; [What it does not do](#what-it-does-not-do) lists the limits.

## Try it

You need Rust (CI uses 1.94.1), a C toolchain, and Python 3 with `venv`.

```sh
cargo build --locked
python3 -m venv .venv
.venv/bin/python -m pip install duckdb==1.5.6
.venv/bin/python scripts/check-transactions.py
```

The [fixture](examples/transactions.ndjson) settles one pending journal
entry, cancels another by deleting both legs, and then delivers older updates
for the cancelled entry. The script reads each published snapshot with DuckDB
and checks that the cancelled legs stay gone:

```text
Verified balanced entries and account order in 3 snapshots
Replay: skipped 12 events, published 0 snapshots
```

This demo reads NDJSON and needs no broker. For Kafka, build with
`--features kafka` and see `target/debug/icepack kafka --help`. The Kafka
reader takes one assigned partition and accepts either icepack's own JSON
events or, with `--format debezium`, Debezium Postgres JSON envelopes.

### Import a table

Use one warehouse per table. For example, save the following changes as
`users.ndjson`:

```jsonl
{"op":"r","source":{"lsn":14},"after":{"user_id":"a","active":true}}
{"op":"c","source":{"lsn":15},"after":{"user_id":"b","active":false,"city":"Lima"}}
{"op":"u","source":{"lsn":16},"after":{"user_id":"a","active":false,"city":null}}
{"op":"d","source":{"lsn":17},"before":{"user_id":"b"}}
```

```sh
target/debug/icepack --warehouse users run --format debezium --key user_id \
  --input users.ndjson --stream users-archive --commit-every 2
target/debug/icepack --warehouse users inspect --verify
target/debug/icepack --warehouse users scan --rows
target/debug/icepack --warehouse users scan --snapshot 1 --rows
```

- Supply `--key tenant_id,user_id` for a composite key in either input
  format. Otherwise the Debezium Kafka adapter uses the names in the JSON
  message key. Without a message key,
  the default is `(shop_id,id)` if `shop_id` is present, or `id` otherwise.
  Use an explicit key if the default is not the table's primary key. Key
  columns must be non-null integers, strings or booleans and cannot change
  type or order. Represent key changes as delete + insert.
- Both plain and `schema`/`payload` envelopes need a numeric `source.lsn`.
  `r`, `c` and `u` carry complete `after` images, not patches. `d` needs
  the key in `before`; null Kafka tombstones are skipped. Equal LSNs for
  the same key are duplicates, not separately ordered changes. File offsets
  are zero-based line numbers; only extend an archive under the same stream ID.
- The snapshot stores inferred column names and types. Integers use signed
  64-bit storage, fractions use doubles, and strings and booleans retain
  their JSON types. Arrays and objects use JSON text in Parquet. Connector
  logical types (such as dates or base64 decimals) aren't decoded. New fields
  are nullable. Null-only fields have no physical type until a non-null
  value arrives. Missing values read as null, including in reused files.
  Incompatible types and case-insensitive name collisions stop publication.
  There is no drop, rename or type conversion. Input frames are limited to 1 MiB.
- `scan --rows` returns source rows. `scan --shop N --rows` is the normalized
  demo view and requires an integer `shop_id` leading key. It adds `seq`,
  `op` and `version` only when none of those names are source columns.
  `inspect` shows the snapshot schema; use `union_by_name=true` when querying
  mixed generations of copy-on-write Parquet directly. Do not glob the warehouse.
- **Format change:** v2 uses a different SQLite key and Parquet field layout.
  Replay v1 input into a **new** directory. The writer refuses to upgrade an
  old warehouse in place; keep the previous binary for its history.

To run the Kafka smoke test locally (Docker Compose, CMake, Bash, `jq`):

```sh
docker compose up -d --wait kafka
cargo build --locked --features kafka --bin icepack
ICEPACK_KAFKA_BROKERS=127.0.0.1:9092 \
ICEPACK_KAFKA_CONTAINER="$(docker compose ps -q kafka)" \
  bash scripts/check-kafka.sh target/debug/icepack
docker compose down
```

It publishes an insert and an update, runs the CLI twice, and checks that the
second run resumes at the next offset and publishes the updated row.

### Verify a captured workload

The published performance benchmarks use generated workloads. To verify an
independent capture, export the schemaless Debezium values from one ordered
partition, including its initial snapshot, as one JSON value per line.
Represent Kafka null tombstones as `null`. This comparison script expects the
`payments` columns (`shop_id`, `id`, `day`, `amount`, `status`, `currency`,
`note`), with `REPLICA IDENTITY FULL` for delete row images. File replay uses
zero-based archive positions rather than original broker offsets.

Export the source table after the final captured change with no intervening
writes. For example, in `psql`, using your own capture and destination paths:

```sql
\copy (SELECT shop_id, id, day, amount, status, currency, note FROM payments) TO 'postgres-final.csv' WITH (FORMAT csv, HEADER true)
```

With the same DuckDB dependency as the demo:

```sh
cargo build --locked --release
.venv/bin/python scripts/verify-capture.py --binary target/release/icepack \
  --capture captured-values.ndjson --postgres-csv postgres-final.csv \
  --check-recovery
```

This runs entirely offline in throwaway warehouses. It checks the published
Parquet with DuckDB against the independent export, including all row values,
duplicates, and missing rows. It replays the same archive and requires zero
new commits. With `--check-recovery` it also aborts a separate process before
publication, verifies that the prior snapshot and offset remain visible if
one was published, then compares the recovered snapshot. The JSON report
includes the input and binary hashes and initial ingest measurements, not raw
rows. Keep private inputs out of Git. This verifies the supplied capture, not
its provenance, Kafka transport performance, or results against another
engine.

## How it works

```mermaid
flowchart TD
    Source["CDC: NDJSON, Kafka, or generator"] --> Arrow["Bounded Arrow batches"]
    Arrow --> Stage["SQLite staging: latest change per key"]
    Stage --> State["Check committed state and tombstones"]
    State --> Merge["DuckDB: merge unchanged rows from the old Parquet"]
    Merge --> Files["Write and sync Parquet and manifests"]
    Files --> Publish["SQLite transaction: publish snapshot, state, and offset"]
```

A Parquet file on disk is not part of the table until a published snapshot
points at it. Readers start from the snapshot, never from the directory.

What it guarantees:

- **Replay is safe.** On restart, input at or below the committed offset is
  skipped. The offset only says where to resume, not which change wins.
- **The latest change wins.** For each primary key, the greatest source
  sequence wins: log file number, then byte position, then event index.
- **Deletes stay deleted.** A delete leaves a tombstone with its sequence, so
  an older update that arrives late cannot bring the row back.
- **Publishing is atomic.** Files are written and synced first. One SQLite
  transaction then publishes the snapshot, key state, and offset. A crash
  before that leaves the previous snapshot readable. If another writer got
  there first, the writer rechecks its changes against the new state.

For copy-on-write, SQLite finds the previous and new live partitions of
winning keys. A move touches both; a delete needs only the old location.
Untouched manifest references carry forward without opening their files.
DuckDB reads the touched partitions in key order, with a 256 MB memory setting
and spill space in `merge.tmp/`. A streaming merge replaces or removes matching
rows using only that partition's changes. An empty partition drops out of the
manifest list. SQLite persists the sequence, location and tombstone per key,
not a copy of the row. A publication conflict rechecks the schema and the
winning keys against the new parent.

How the files are laid out:

- Rows are partitioned by a stable hash of the key modulo `--buckets`
  (integer `shop_id` modulo the count when it leads the key) and by `day`
  when it is a signed 32-bit integer, otherwise day zero. Files are sorted by key.
- Row groups hold up to 8,192 rows (`--row-group-rows`); files aim for about
  128 MiB (`--target-bytes`).
- Snappy by default, Zstd with `--compression zstd`.

## Historical measurements

The benchmark and fault-injection results in this section predate the v2
schema, key encoding and merge implementation. They describe the recorded
runs, **not** current performance or a measured improvement for v2.

### Benchmark: icepack vs Debezium + Iceberg

[`bench/run.py`](bench/run.py) points icepack and the Apache Iceberg Kafka
Connect sink at the same Kafka topic: 1,000,000 changes captured by Debezium
from one Postgres table (550,000 inserts, 370,000 updates, 80,000 deletes,
605 MB of JSON). Each one catches up from offset zero with a five-second
commit interval. Both tables are then compared with Postgres row for row.

![Throughput, memory, CPU, file count, scan times before and after compacting the Iceberg table, compaction cost and crash-test results.](bench/results/summary.png)

| Median of three runs | icepack | Debezium + Iceberg sink | Same table after compaction |
| --- | ---: | ---: | ---: |
| Catch-up time (s) | 38.0 [35.8–39.9] | 39.5 [31.1–46.4] | |
| Changes per second | 26,322 | 25,306 | |
| CPU time (core-seconds) | 34.4 | 43.5 | |
| Peak resident memory (MB) | 831 | 1,942 (502 idle) | |
| Commits | 20 | 5 | |
| Data files / delete files | 56 / 0 | 280 / 504 | 56 / 0 |
| Table bytes on disk | 11,929,139 | 19,158,115 | 9,135,797 |
| DuckDB full-table aggregate | 10.2 ms | 309.9 s | 8.9 ms |
| DuckDB one shop | 4.9 ms | 26.8 s | 5.0 ms |
| DuckDB one day by status | 5.3 ms | 46.6 s | 5.7 ms |
| Final rows equal to Postgres | 470,000 of 470,000 | 470,000 of 470,000 | 470,000 of 470,000 |

**Compaction.** After the clean runs, [`bench/compact.py`](bench/compact.py)
compacts the sink's table once with Spark 3.5.8 and Iceberg 1.10.1 (Java 17,
`local[*]` on the same VM): `rewrite_data_files` with `rewrite-all` rewrites
every data file with its deletes applied, then `rewrite_position_delete_files`
drops the position delete files that still pointed at the old files. The
table was idle while it ran.

| One compaction of the sink's table | |
| --- | ---: |
| Wall time, including Spark startup (s) | 17.7 |
| Time inside the two procedures (s) | 13.9 |
| CPU time (core-seconds) | 49.7 |
| Peak resident memory (MB) | 1,372 |
| Data files rewritten / written | 280 / 56 |
| Delete files removed | 504 |
| Bytes read (data + position deletes) | 17,625,317 |
| Bytes written | 9,135,797 |

**Where the scan gap goes.** To separate file count from delete merging,
DuckDB also read each table's data files as plain Parquet with no delete
files applied. That answer is wrong for the uncompacted table, since it
still holds the old row versions, so it only measures the cost of opening
the files.

| DuckDB scan | Iceberg as written (280 data + 504 delete files) | Its 280 data files, no deletes | Compacted (56 data files) | Its 56 data files as Parquet | icepack (56 files) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full-table aggregate | 309.9 s | 19.4 ms | 8.9 ms | 5.1 ms | 10.2 ms |
| One shop | 26.8 s | 16.7 ms | 5.0 ms | 4.6 ms | 4.9 ms |
| One day by status | 46.6 s | 9.3 ms | 5.7 ms | 3.2 ms | 5.3 ms |

Reading 280 files instead of 56 costs 6 to 14 ms. Applying the 504 delete
files costs the other 27 to 310 seconds, so almost the whole gap is delete
merging. Once compacted, the Iceberg table scans as fast as icepack's.

**Crash test.** The driver replays the topic itself, so it knows the exact
table after every offset. It killed icepack with `SIGKILL` eight times
mid-ingest. After every kill the published table equalled the replay up to
the committed offset, and files from the interrupted commit never reached
readers. After the last restart the table matched an uninterrupted run and
Postgres. The Iceberg sink was killed three times and also ended up equal to
Postgres, with no duplicate keys.

Read these numbers with care:

- **Ingest speed is close to a tie.** icepack rewrites the affected files on
  every commit, so it slows down as the table grows: 46,264 changes/s at
  300,000 changes, 26,322 at 1,000,000. The sink appends and defers the work.
- **The scan gap is that deferred work, not Rust vs Java.** The sink writes
  a delete file for every update and delete and leaves the merge to the
  reader. As the sink left it, DuckDB 1.5.6 took 27 to 310 seconds per query;
  after one Spark compaction (17.7 s, 49.7 core-seconds) the same queries took
  5 to 9 ms, level with icepack. icepack pays that cost on every commit
  instead. I compacted once, after ingest, at this size; compaction running
  alongside ingest is measured in the next section, and a table larger than
  its memory in the one after.
- **Memory** compares one icepack process with a whole Connect worker JVM,
  which idled at 502 MB in this run.
- **Scope.** One 4-vCPU, 16 GB VM, one partition, local disk, warm page
  cache. The measured icepack build knew only this table's schema; the sink is
  general. Postgres 16, Kafka 3.9.2, Debezium 3.7.1, iceberg-kafka-connect
  0.6.19 (Iceberg 1.5.2), Java 21; compaction with Spark 3.5.8 and Iceberg
  1.10.1 on Java 17.

To reproduce it (Docker Compose, Python 3.10+, about 40 minutes, mostly the
Iceberg scans):

```sh
cargo build --locked --release --features kafka
python3 -m venv bench/work/venv
bench/work/venv/bin/pip install -r bench/requirements.txt
bench/work/venv/bin/python bench/run.py      # writes bench/results/results.json
bench/work/venv/bin/python bench/report.py   # renders bench/results/summary.png
```

`--changes 300000 --runs 1` is a quick pass. Every number, including each
kill, is in [`bench/results/results.json`](bench/results/results.json).

### Benchmark: ingest under concurrent queries

[`bench/under_load.py`](bench/under_load.py) reuses the same 1,000,000
captured changes and copies them into a fresh one-partition topic per
scenario, either all at once (catch-up) or at 5,000 changes/s (live stream).
One consumer ingests it with a five-second commit interval while two reader
processes (DuckDB 1.5.6, two threads and 3 GB each) loop over the three
queries above against the newest published snapshot, with a 60 s limit per
query. The driver replays the topic itself, so every reader answer is checked
against the exact table at that snapshot's offset, and the final table
against the full replay. In one live sink run, Spark compacts the table in a
loop, 30 s after each attempt ends.

| 1,000,000 changes | icepack | Iceberg sink |
| --- | ---: | ---: |
| Catch-up alone (s, changes/s) | 35.4 (28,238) | 32.3 (31,003) |
| Catch-up with readers (s, changes/s) | 39.8 (25,154) | 38.2 (26,150) |
| Live 5,000/s alone (changes/s) | 4,963 | 4,924 |
| Live 5,000/s with readers (changes/s) | 4,933 | 4,891 |
| Live with readers, visibility lag p50 / p99 / max (s) | 4.3 / 8.4 / 8.9 | 4.8 / 7.7 / 8.1 |
| Live with readers, queries completed (all three) | 38,295 | 581 |
| Live with readers, queries per minute | 11,334 | 170 |
| Live with readers, latency p50 / p95 / max | 5–6 ms / 10–11 ms / 39 ms | 15–19 ms / 34–51 ms / 15.6 s |
| Live with readers, queries over the 60 s limit | 0 | 4 |
| Reader answers wrong | 0 of 38,295 | 0 of 581 |
| Final table equal to the replay | yes | yes |

Visibility lag runs from Kafka acknowledging a change to the first published
snapshot that contains it, polled every 100 ms. Latency ranges span the three
queries. With readers, icepack's catch-up answered 6,910 queries (0 wrong);
the sink's answered 256 (0 wrong).

**Compaction during ingest.** All five Spark compaction attempts on the live
sink table failed with `Cannot commit rewrite because of a ValidationException
or CommitFailedException`: each rewrite took 8 to 28 s, and the sink committed
new snapshots in that time. Ingest kept its rate (4,911 changes/s) and readers
stayed correct (0 wrong of 1,122), but the table was never compacted while
the stream ran. Iceberg's `partial-progress.enabled` option, which the error
suggests, was not tried.

Read these numbers with care:

- **Readers do not slow either writer much.** Two readers cost icepack 11%
  of its catch-up rate and the sink 16%; at 5,000 changes/s both kept up.
- **The read gap is delete merging again.** The sink's completed queries are
  fast at the median, but a few took seconds and four hit the 60 s limit, 240
  of the two readers' 409 seconds. The final as-written table took DuckDB
  239 s for one full-table aggregate after the catch-up, and over 300 s after
  each live run; one Spark compaction afterwards (12 to 42 s) brought it back
  to an exact match with the replay.
- **Freshness is the commit interval.** Both engines published 33 to 39
  snapshots per live run and made every change visible within 9.3 s.
- **Scope.** Same VM and versions as above, one run per scenario, one
  partition; reader and writer share the 4 vCPUs.

To reproduce it (after the setup above, about 90 minutes):

```sh
bench/work/venv/bin/python bench/under_load.py  # writes bench/results/under_load.json
```

`--only icepack.live_readers` runs one scenario; `--changes 100000` is a
quick pass. Every number is in
[`bench/results/under_load.json`](bench/results/under_load.json).

### Benchmark: growing past a memory cap

[`bench/growth.py`](bench/growth.py) measures write amplification and
compaction cost as both tables grow larger than the memory they are given.
icepack, the sink's Connect worker and the Spark compaction each run in their
own cgroup capped at 1 GiB with no swap
([`bench/growth.compose.yaml`](bench/growth.compose.yaml)); the cap counts
page cache, so neither side can keep its table cached in the VM's 16 GB.
The JVM heaps get 640 MiB of it (1,280 MiB under a doubled cap).

The driver grows the Postgres table in stages with `COPY` (256-byte notes,
64 shops), lets each side ingest the growth, and compacts the Iceberg table.
Then, at each stage, it commits one window of 200,000 changes (55% inserts,
37% updates, 8% deletes, about 168 MB of Debezium JSON) and measures each
side catching up from it: icepack committing every 50,000 changes, the sink
every five seconds, then one Spark compaction of the sink's table
(`rewrite_data_files` with `rewrite-all`, `rewrite_position_delete_files`,
then `expire_snapshots` keeping the newest). Bytes read and written are the
cgroup's `io.stat` counters with the page cache dropped first, so they count
what reached the disk, including the JVMs reading their jars. After every
stage both tables are compared with Postgres by row count, distinct keys and
column sums. If a compaction is killed for memory, the driver records it and
runs it again under twice the cap. icepack's time includes process start;
the sink's runs from the worker being ready (11–12 s after start) to its
last commit; compaction's includes Spark start and snapshot expiry.

| Stage | 2,094,000 rows | 4,094,000 rows | 8,094,000 rows |
| --- | ---: | ---: | ---: |
| Window input, Kafka JSON (MB) | 168 | 169 | 169 |
| icepack table + SQLite catalog before the window (GB) | 0.40 + 0.08 | 0.79 + 0.16 | 1.59 + 0.33 |
| Iceberg table before the window (GB) | 0.22 | 0.44 | 0.87 |
| **icepack** time (s) | 25 | 40 | 66 |
| icepack CPU (core-s) | 22 | 37 | 56 |
| icepack disk read (GB) | 1.95 | 3.87 | 7.77 |
| icepack disk written (GB) | 2.79 | 5.24 | 9.05 |
| icepack bytes written per input byte | 16.6 | 31.1 | 53.6 |
| **Sink** time (s) | 24 | 23 | 22 |
| Sink CPU (core-s) | 48 | 43 | 38 |
| Sink disk written (MB) | 25 | 25 | 25 |
| Sink data / delete files after the window | 168 / 224 | 168 / 198 | 168 / 183 |
| **Spark compaction** under 1 GiB | completed | killed for memory | killed for memory |
| Compaction memory cap that completed (GiB) | 1 | 2 | 2 |
| Compaction wall time incl. Spark start (s) | 28 | 24 | 25 |
| Compaction CPU (core-s) | 74 | 66 | 76 |
| Compaction disk read (GB) | 0.51 | 0.71 | 1.16 |
| Compaction disk written (GB) | 0.28 | 0.50 | 0.94 |
| Sink + compaction bytes written per input byte | 1.8 | 3.1 | 5.7 |
| Both tables equal to Postgres | yes | yes | yes |

The same run before copy-on-write commits merged through DuckDB, when the
SQLite catalog kept a JSON copy of every live row and rebuilt partitions from
it:

| icepack, same window | 2,094,000 rows | 4,094,000 rows | 8,094,000 rows |
| --- | ---: | ---: | ---: |
| Time (s), before → after | 110 → 25 | 793 → 40 | 2,161 → 66 |
| CPU (core-s) | 44 → 22 | 127 → 37 | 300 → 56 |
| Disk read (GB) | 7.28 → 1.95 | 41.33 → 3.87 | 91.58 → 7.77 |
| Disk written (GB) | 4.88 → 2.79 | 7.12 → 5.24 | 10.55 → 9.05 |
| SQLite catalog before the window (GB) | 0.84 → 0.08 | 1.71 → 0.16 | 3.44 → 0.33 |

- **The catalog was most of icepack's state past the cap.** With row copies in
  SQLite, icepack's table plus catalog grew to 5.0 GB at 8.1 M rows and the
  window took 2,161 s while reading 92 GB from disk. Reading unchanged rows from
  the Parquet files instead cut the catalog by about 10x, the window to 66 s
  (33x faster) and disk reads to 7.8 GB. The window's time still grows with
  the table, from 25 to 40 to 66 s.
- **icepack still writes far more than the sink.** It rewrites the data files
  each commit touches, so it wrote 2.8, 5.2 and 9.1 GB, 17 to 54 bytes per
  input byte, against the sink's 25 MB per window.
- **The sink's ingest cost does not depend on table size.** It appends: about
  22–24 s and 25 MB written per window at every stage.
- **The deferred work lands on compaction, which grows with the table.**
  `rewrite-all` rewrites the whole table, so a compaction wrote 0.28, 0.50 and
  0.94 GB at the three stages. Counting one compaction per window, the sink
  wrote 1.8, 3.1 and 5.7 bytes per input byte, against icepack's 17 to 54.
  At 8.1 M rows, sink plus compaction took 47 s against icepack's 66 s. I
  compacted after every window and did not measure less frequent compaction.
- **Compaction needs memory that ingest does not.** Spark was killed for
  memory under the 1 GiB cap at the 4.1 M and 8.1 M stages (after 278 s and
  34 s) and finished under 2 GiB in 24–25 s. In the earlier run it passed at
  4.1 M rows, so the 4.1 M stage sits near the limit. icepack and the sink
  worker reached the cap but were never killed.
- **Scope.** One run per stage on the same 4-vCPU VM and local disk; the cap,
  not the VM's 16 GB, sets the memory. The before column is the previous run
  of this benchmark on the same VM.

The same benchmark with Sail ([LakeSail](https://github.com/lakehq/sail),
`pysail` 0.7.3) compacting instead of Spark, run with
`--compactor sail` under the same cap:

| Sail compaction | 2,094,000 rows | 4,094,000 rows | 8,094,000 rows |
| --- | ---: | ---: | ---: |
| Under 1 GiB | completed | killed for memory | killed for memory |
| Memory cap that completed (GiB) | 1 | 2 | 2 |
| Wall time incl. server start (s), Sail vs Spark | 2.3 vs 28 | 2.5 vs 24 | 18.6 vs 25 |
| CPU (core-s), Sail vs Spark | 3.9 vs 74 | 6.4 vs 66 | 43 vs 76 |
| Disk written (GB), Sail vs Spark | 0.24 vs 0.28 | 0.46 vs 0.50 | 0.91 vs 0.94 |
| Disk read (GB), Sail vs Spark | 0.52 vs 0.51 | 0.64 vs 0.71 | 30.5 vs 1.16 |
| Data files after compaction, Sail vs Spark | 258 vs 56 | 273 vs 56 | 280 vs 56 |
| Sink + compaction bytes written per input byte | 1.5 | 2.9 | 5.5 |
| Both tables equal to Postgres | yes | yes | yes |

- **Sail was faster, not leaner.** It finished each compaction in 2–19 s
  against Spark's 24–28 s, mostly because there is no JVM to start, and it
  needed the same memory: 1 GiB at 2.1 M rows, 2 GiB past that. At 8.1 M rows
  under 2 GiB it read 30.5 GB from disk, which I take to be spill; I did not
  confirm that.
- **It is not the same procedure.** Sail 0.7.3's `rewrite_data_files` refuses
  tables with delete files, and `rewrite_position_delete_files` and
  `expire_snapshots` are not implemented. The benchmark rewrites the table
  with `INSERT OVERWRITE t SELECT * FROM t`, which applies the deletes, and
  removes files the current snapshot no longer references itself. The result
  has 5x as many data files as Spark's `rewrite-all`.

To reproduce it (about an hour; it needs passwordless `sudo` to create the
cgroup and drop the page cache):

```sh
bench/work/venv/bin/python bench/growth.py   # writes bench/results/growth.json
bench/work/venv/bin/python bench/growth.py --compactor sail --out bench/results/growth-sail.json
```

`--stages 20000,40000 --window 10000` is a quick pass, and `--memory-mb`
changes the cap. Every number is in
[`bench/results/growth.json`](bench/results/growth.json).

### Fault injection

[`bench/faults.py`](bench/faults.py) stops icepack at one chosen step of a
commit while it consumes a real Kafka partition, then checks what readers see
against an independent replay of the topic. A commit writes Parquet data,
then manifests and the snapshot, then one SQLite transaction that moves the
head, writes key state, and advances the Kafka offset. There is no separate
Kafka offset commit: the offset lives in that transaction, and a restart
seeks to it.

The topic holds 60,000 Debezium changes plus 2,900 duplicates: every 2,000
records the previous 100 are sent again, as a producer that lost its acks
without idempotence would. icepack committed every 5,000 records. Each mode
ran 28 scenarios on a fresh table:

- **Kill at each step (18).** `ICEPACK_FAULT=<step>:<n>` aborts the process
  the n-th time a commit reaches that step, three times per step: after a
  partition's data files, after all manifests, after the snapshot, after the
  head moves, after the offset and key state are written, and after the
  transaction commits but before the writer is told (a lost acknowledgement).
- **`fsync` fails with EIO (8).** `strace` fails the n-th `fsync` at eight
  points spread over the run.
- **Broker (2).** The broker is paused for 5 seconds, or restarted, during
  ingest.

After each fault the script checks the table against the replay at the
committed offset, restarts the writer from its durable offset, and checks the
final table, duplicate keys, and leftover files.

| Result | Copy-on-write | Merge-on-read |
| --- | ---: | ---: |
| Scenarios where the table equalled the replay, before restart and at the end | 28 / 28 | 28 / 28 |
| Kills before the catalog commit: offset and snapshot stayed at the previous commit | 15 / 15 | 15 / 15 |
| Lost acknowledgements: commit visible after the crash, applied again on restart | 3 / 3, 0 | 3 / 3, 0 |
| EIO during a commit: writer exited, previous snapshot kept, one orphan removed by `gc --apply` | 7 / 7 | 7 / 7 |
| Broker pause or restart: ingest finished without a restart | 2 / 2 | 2 / 2 |
| `fsync` calls in one clean run | 829 | 1,165 |

The run found two problems, both fixed in the same change:

- **A broker restart stopped ingest.** icepack exited with `AllBrokersDown`
  instead of waiting for librdkafka to reconnect. The table was still correct
  (offset 9,999 committed, nothing lost), but the process needed a restart.
  It now waits through `AllBrokersDown` and broker transport failures; the
  restart scenario finished in 14.3 seconds (copy-on-write) and 14.4
  (merge-on-read).
- **An EIO while creating the catalog left it out of WAL mode.** SQLite
  retried the first write and kept the file in rollback-journal mode while
  `PRAGMA journal_mode=WAL` had already answered `wal`. icepack now switches
  again after creating the schema and refuses to start in any other mode.
  An EIO on any of the first four `fsync` calls, all made while creating the
  catalog, is absorbed by SQLite and the writer continues; in the matrix that
  is the first EIO point, and its table still matched the replay.

The same matrix runs in-process in [`tests/faults.rs`](tests/faults.rs) on
every CI build: each of the six steps, in both modes, as a killed process, a
returned error, and a retry by the same writer, 36 cases. A retry after a lost
acknowledgement publishes nothing new.

These are process crashes on a local file system, not power loss: data the
kernel had accepted survives. One partition, one writer, the same VM as the
benchmark above. To reproduce, with Kafka from `compose.yaml` running:

```sh
cargo build --locked --release --features kafka
bench/work/venv/bin/python bench/faults.py --out cow.json
bench/work/venv/bin/python bench/faults.py --skip-fill --mode mor --out mor.json
```

Every scenario is in [`bench/results/faults.json`](bench/results/faults.json).

### Benchmark: file layout

```sh
cargo run --locked --release -- bench --records 10000 --shops 8 --runs 6 --micro-batch-rows 500
```

This writes the same 10,000 rows for eight shops three ways, then scans one
shop: one row per file, a 500-row micro-batch writer (like a count-based
Kafka sink), and icepack's sorted, compacted snapshot.

| Median [min–max] of six runs | One row per file | 500-row micro-batch | Compacted |
| --- | ---: | ---: | ---: |
| Write time (ms) | 3,535.0 [2,963.6–4,094.8] | 16.2 [10.6–19.4] | 77.8 [70.0–125.1] |
| Shop 0 scan time (ms) | 206.69 [188.59–259.44] | 4.92 [4.64–6.95] | 1.55 [1.44–1.78] |
| Data files written | 10,000 | 20 | 1 |
| Parquet bytes on disk | 27,247,052 | 184,026 | 127,482 |
| Files opened for shop 0 | 1,250 | 20 | 1 |
| Parquet bytes requested for shop 0 | 3,229,196 | 180,866 | 102,478 |

![Parquet bytes on disk and requested by the shop 0 scan for all three layouts.](docs/layout-benchmark.svg)

icepack takes longer to write than the micro-batch writer, but uses 30.7%
fewer bytes on disk and reads 43.3% fewer bytes for the shop 0 scan. Same VM
as above (Ubuntu 22.04, Rust 1.94.1, release mode), fresh directory per run,
OS cache not cleared, every scan checked against the expected rows. icepack's
write time includes its catalog and publication; the baselines keep neither.
For finer timings, run `cargo bench --locked --bench pipeline`.

## What it does not do

- **One source order.** Sequences must be comparable for a key. The Kafka
  reader takes one partition; offsets from different partitions are not a
  global order.
- **Cheap small writes.** Copy-on-write rewrites the live data in each
  affected partition, so a small change can rewrite many rows. A
  merge-on-read mode writes new rows and equality deletes instead, and
  readers must combine them.
- **A native Iceberg catalog.** The catalog is SQLite, not an Iceberg table.
  `icepack iceberg` exports Iceberg v2 metadata over the same Parquet files,
  so DuckDB and Amazon Athena can read either write mode and older snapshots;
  see [docs/iceberg.md](docs/iceberg.md). The Athena steps are documented but
  I have not run them against an AWS account.
- **A total memory cap.** The ingestion budget bounds Arrow payload buffers,
  not decoded rows, query results, Parquet encoders or the whole process.
- **Ledger rules.** The demo checks that journal entries balance. The
  pipeline itself does not enforce that.

## Repository map

| Path | What is there |
| --- | --- |
| [`src/`](src/) | CLI, pipeline, and the layout benchmark |
| [`icepack-ingest`](crates/icepack-ingest/), [`icepack-state`](crates/icepack-state/) | Input adapters, event schema, source ordering |
| [`icepack-memory`](crates/icepack-memory/) | Arrow batches and the input buffer budget |
| [`icepack-compact`](crates/icepack-compact/) | Parquet writing, metadata, scan pruning |
| [`icepack-commit`](crates/icepack-commit/) | SQLite key state, manifests, publication |
| [`icepack-iceberg`](crates/icepack-iceberg/) | Iceberg v2 metadata export for DuckDB and Athena |
| [`bench/`](bench/) | Debezium + Iceberg comparison and crash harness |

## Tests

```sh
cargo fmt --all --check
cargo machete
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --workspace --all-features
```

The all-features build includes Kafka and needs a C toolchain and CMake.

| Claim | Check |
| --- | --- |
| The latest sequence wins; a late update cannot revive a deleted key | [Convergence tests](tests/convergence.rs), in both write modes |
| Incremental snapshots match full replay; untouched files are reused and moves publish atomically | [Partition and schema tests](tests/incremental.rs) |
| A competing writer rechecks published state; an abrupt exit keeps the previous snapshot and offset | [Publication tests](tests/transactions.rs) |
| Replaying identical input publishes nothing new | [Replay smoke test](scripts/check-replay.sh) |
| A restarted Kafka reader resumes at the next offset | [Kafka smoke test](scripts/check-kafka.sh), with a real broker in CI |
| Another engine reads the same answer | [DuckDB transaction check](scripts/check-transactions.py) |
| An Iceberg reader sees the same rows as icepack, now and at an older snapshot | [DuckDB Iceberg check](scripts/check-iceberg.py), in both write modes |
| A killed writer leaves a table equal to a clean replay | [`bench/run.py`](bench/run.py) |
| A crash, EIO, or lost acknowledgement at any commit step leaves a table equal to a replay | [Fault tests](tests/faults.rs), [`bench/faults.py`](bench/faults.py) with a real broker |

## License

[MIT](LICENSE)
