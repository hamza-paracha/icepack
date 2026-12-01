# icepack

icepack is a local lakehouse-style pipeline in Rust that turns change data
capture (CDC) into queryable Parquet snapshots. A transaction can arrive as
pending, settle later, or be cancelled. icepack uses the source order of those
changes to publish the current state, even when input is replayed or arrives
out of order.

## Why I built it

I like working with data, and I built this to better understand the datasets I
work with at RBC. When I query a table, I usually see the end result. I wanted
to see the steps before that: what happens when updates arrive out of order,
and what happens to my numbers if a pipeline stops halfway through and runs
again?

This is a personal project, so I use synthetic data to try those cases
locally. It's something I want to carry into future data science and
engineering work: being able to explain where a number came from, or fix the
pipeline when it doesn't add up.

## Try the transaction CDC demo

From the repo root, with Rust and Python 3 (including `venv`):

```sh
cargo build --locked
python3 -m venv .venv
.venv/bin/python -m pip install duckdb==1.5.6
.venv/bin/python scripts/check-transactions.py
```

The [fixture](examples/transactions.ndjson) settles one CAD transaction and
cancels another with a delete. An older update arrives after the cancellation,
but it can't bring the row back. The script ingests the fixture in copy-on-write
mode, follows the committed snapshot's manifests, and verifies in DuckDB that
only the settled transaction remains. The SQL projects the stored fields
`shop_id`, `id`, and `amount` as `account_id`, `txn_id`, and `amount_cents`.
Replaying the file skips all five events and publishes no new snapshot.

The demo runs from NDJSON and doesn't need a broker. For a stream, icepack
can consume normalized CDC JSON from an assigned Kafka partition; build with
`cargo build --locked --features kafka` and see `target/debug/icepack kafka --help`.
The [generated-data replay check](scripts/check-replay.sh) takes Bash and `jq`.

## How it works

```mermaid
flowchart TD
    Source["CDC input: generated, NDJSON, or Kafka"] --> Arrow["Pipeline: bounded Arrow RecordBatches"]
    Arrow --> Stage["SQLite staging: keep the newest change per key"]
    Stage --> State["Compare against committed state, including tombstones"]
    State --> Files["Write and sync Parquet files and manifests"]
    Files --> Commit["SQLite WAL transaction: publish snapshot head, key state, and offset"]
```

**Ordering.** The input offset tells icepack where to resume reading. To decide
which change wins for a key `(shop_id, id)`, it compares the source log file,
byte position, and event index, in that order. A repeat of all three is a duplicate.
If a delete at position 120 arrives before an update at 118 in the same file,
icepack keeps the delete's coordinates (a tombstone). The late update can't
bring the row back.

**Memory and layout.** When the Arrow batch fills, icepack pauses input and
stages the changes in SQLite. That budget covers the input buffers, not the
whole process. The default writer sorts by shop and ID and rewrites only the
affected shop-bucket/day partitions. Sorting nearby IDs together makes the
min/max bounds in each Parquet row group useful: a scan for shop 7 can skip a
group whose shop IDs range from 32 to 63 without reading its rows.

**A file on disk isn't a commit.** The writer syncs the Parquet files and their
manifests before SQLite publishes the snapshot head, key state, and input offset
in one transaction. The write-ahead log (WAL) is SQLite's own journal, not a
separate CDC log. The transaction publishes only if the previous snapshot is
still current. If another writer has committed first, icepack checks the changes
against the new state and retries. If it crashes before publication, readers
still see the old snapshot and the next run resumes from its checkpoint. The
[transaction tests](tests/transactions.rs) exercise both cases.

The Parquet files are standard. The catalog is local to icepack: it borrows
the idea of snapshots from Apache Iceberg, but it isn't an Iceberg table.
Query only the files referenced by a committed copy-on-write snapshot, not
every file in the warehouse. Merge-on-read snapshots also require applying
equality deletes.

## Milestones

- **M2 — CDC deduplication and latest state.** Replay resumes from a committed
  input offset. For each primary key, the newest source-sequenced change wins.
  A delete removes the row from the live view but keeps its source sequence so
  an older update cannot bring it back.
- **M3 — Parquet layout.** The writer builds Arrow record batches from row
  values, then writes Parquet with Snappy or Zstd compression and dictionaries
  for `status`, `currency`, and `op`. The default row-group limit is 8,192 rows;
  128 MiB is the approximate target for a whole file, not a row group.

## Benchmarks

```sh
cargo run --locked --release -- bench --records 10000 --shops 8
```

This local benchmark writes the same 10,000 rows two ways: one file per row,
then a batched write. Both use one partition and Snappy compression. These
figures are from one local run; they are not production estimates.

| Local measurement | One row per file | Compacted |
| --- | ---: | ---: |
| Data files written | 10,000 | 1 |
| Parquet file bytes on disk | 27,357,052 | 127,504 |
| Files opened for shop 0 | 1,250 | 1 |
| Parquet bytes requested for shop 0 | 3,242,946 | 102,500 |
| Rows returned for shop 0 | 1,250 | 1,250 |

![The compacted layout stores 127,504 of 27,357,052 original Parquet bytes and requests 102,500 of 3,242,946 original bytes for a shop 0 scan.](docs/layout-benchmark.svg)

Bytes on disk measure all output files; scan bytes measure what the Parquet
reader requested for one shop. Neither measures query speed.
To try a different batch size or reorder window, run
`target/debug/icepack simulate --help`.
