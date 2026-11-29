# icepack

icepack is a Rust tool that turns a change data capture (CDC) stream into
Parquet snapshots you can query. Say a shop creates an order, marks it as paid,
and then sends the payment update again. That's three events, but if you're
counting orders, you still want one row. icepack keeps track of which change
is current and writes the rows together in Parquet files.

## Why I built it

I like working with data, and I built this to better understand the datasets I
work with at RBC. When I query a table, I usually see the end result. I wanted
to see the steps before that: what happens when updates arrive out of order,
and what happens to my numbers if a pipeline stops halfway through and runs
again?

This is a personal project, so I use generated shop data to try those cases
locally. It's something I want to carry into future data science and
engineering work: being able to explain where a number came from, or fix the
pipeline when it doesn't add up.

## Run it twice

From the repo root, with Rust, Bash, and `jq` installed:

```sh
cargo build --locked
bash scripts/check-replay.sh
```

The [demo](scripts/check-replay.sh) feeds in 1,024 changes and saves a snapshot
every 256 events. Then it starts a fresh process with the same input file. The
first run commits four snapshots. The second skips all 1,024 events and commits
zero. You don't need Kafka to try it.

## How it works

**Ordering.** The input offset tells icepack where to resume reading. To decide
which change wins for a key `(shop_id, id)`, it compares the source log file,
byte position, and event index, in that order. A repeat of all three is a duplicate.
If a delete at position 120 arrives before an update at 118 in the same file,
icepack keeps the delete's coordinates (a tombstone). The late update can't
bring the order back.

**Memory and layout.** When the Arrow batch fills, icepack pauses input and
stages the changes in SQLite. That budget covers the input buffers, not the
whole process. The default writer sorts by shop and ID and rewrites only the
affected shop-bucket/day partitions. Sorting nearby IDs together makes the
min/max bounds in each Parquet row group useful: a scan for shop 7 can skip a
group whose shop IDs range from 32 to 63 without reading its rows.

**A file on disk isn't a commit.** The writer syncs the Parquet files and a
manifest listing them. Then one SQLite transaction publishes the snapshot and
its input offset, but only if the previous snapshot is still current. If
another writer has committed first, icepack checks the changes against the new
state and retries. If it crashes before publication, readers still see the old
snapshot and the next run resumes from its checkpoint. The
[transaction tests](tests/transactions.rs) exercise both cases.

The Parquet files are standard. The catalog is local to icepack: it borrows
the idea of snapshots from Apache Iceberg, but it isn't an Iceberg table.

## Why fewer files help

```sh
cargo run --locked --release -- bench --records 10000 --shops 8
```

This writes the same 10,000 rows two ways: one file per row, then a batched
write. Both use one partition and Snappy compression. For shop 0, the compacted
scan opened **1 file instead of 1,250** and requested **about 97% fewer Parquet
bytes**, returning the same 1,250 rows.

| Measured locally | One row per file | Compacted |
| --- | ---: | ---: |
| Data files written | 10,000 | 1 |
| Files opened for shop 0 | 1,250 | 1 |
| Parquet bytes requested for shop 0 | 3,242,946 | 102,500 |

Those are bytes requested by the local Parquet reader, not a query speedup.
To try a different batch size or reorder window, run
`target/debug/icepack simulate --help`. For Kafka input, build with
`cargo build --locked --features kafka`.
