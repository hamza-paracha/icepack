# Querying icepack tables from DuckDB and Amazon Athena

`icepack iceberg` publishes a warehouse as an [Apache Iceberg](https://iceberg.apache.org/spec/)
v2 table. It writes metadata only: the Parquet files stay where icepack
committed them, and `<warehouse>/metadata/` gains the files an Iceberg reader
needs to find them.

```text
warehouse/
  catalog.sqlite              icepack's own catalog, still the source of truth
  objects/<uuid>/*.parquet    data and equality-delete files (unchanged)
  metadata/
    v6.metadata.json          schema, partition spec, snapshot history
    snap-6.avro               manifest list of snapshot 6
    manifest-6-data.avro      data files visible in snapshot 6
    manifest-6-deletes.avro   equality deletes (merge-on-read only)
    version-hint.text         "6"
```

## How icepack maps to Iceberg

| icepack | Iceberg |
| --- | --- |
| Snapshot version `N` | Snapshot id `N` and sequence number `N` |
| Snapshot schema | Stable field ids: 1–6 for metadata, 7 onward for inferred fields in discovery order |
| `day` of a manifest's partition | `identity(_icepack_day)` partition value |
| Integer and text footer min/max | `lower_bounds` and `upper_bounds`, used to skip files |
| Copy-on-write data files | Data manifest; replaced files simply drop out of the next snapshot |
| Merge-on-read key files | Equality deletes on the inferred key field ids |

The merge-on-read rule "a delete hides rows in strictly older files" is the
Iceberg rule "an equality delete applies to data files with a lower sequence
number", so readers resolve updates and deletes without icepack. The export
covers the whole history, so every committed snapshot is available for time
travel. It is idempotent; run it again after new commits.

The key bucket is not an Iceberg partition transform, so it is not declared.
Only resolved fields are exported. Nested JSON is stored as text. Source names
that conflict with metadata (`log_file`, `log_pos`, `event_index`, `op`,
`schema_version`) or start with `_icepack_` get an extra `_icepack_` prefix.

Warehouses written before field ids were added cannot be exported; the command
says so and the stream has to be ingested into a new warehouse.

## Local DuckDB

```sh
cargo run -- --warehouse /tmp/demo simulate --events 20000 --mode mor --commit-every 5000
cargo run -- --warehouse /tmp/demo iceberg
```

```sql
INSTALL iceberg; LOAD iceberg;

SELECT status, count(*), sum(amount)
FROM iceberg_scan('/tmp/demo') GROUP BY ALL;

-- history and time travel
SELECT * FROM iceberg_snapshots('/tmp/demo');
SELECT count(*) FROM iceberg_scan('/tmp/demo', snapshot_from_id => 2);
```

`scripts/check-iceberg.py` runs in CI. For both write modes it compares every
row DuckDB returns, at the head and at an older snapshot, with what
`icepack scan` returns.

## Amazon Athena powered by DuckDB

Athena's DuckDB engine (preview, December 2026) reads Iceberg v2 and v3 tables
with Parquet data files through the AWS Glue Data Catalog, including equality
deletes. An exported warehouse is such a table once it is in S3:

```sh
# 1. Export with the address the files will have in S3, then upload.
icepack --warehouse /tmp/demo iceberg --location s3://my-bucket/icepack/orders
aws s3 sync /tmp/demo s3://my-bucket/icepack/orders --exclude '*.sqlite*' --exclude '*.lock'

# 2. Register the metadata file the export printed as `metadata_location`.
aws glue create-table --database-name lake --table-input '{
  "Name": "orders",
  "TableType": "EXTERNAL_TABLE",
  "Parameters": {
    "table_type": "ICEBERG",
    "metadata_location": "s3://my-bucket/icepack/orders/metadata/v4.metadata.json"
  }
}'
```

Iceberg metadata stores absolute paths, so an export made with an `s3://`
location is for S3 readers; run `icepack iceberg` without `--location` to
point the metadata back at the local files. After new commits, export and sync
again, then move the pointer with `aws glue update-table`.

The table can then be queried in the Athena console from a workgroup that uses
the DuckDB engine, or from a local DuckDB session through the Athena
extension. The second form is the workflow AWS announced: develop the query
against the local export, then run the same SQL against Athena.

```sql
CREATE EXTENSION REPOSITORY aws.amazon.com;
INSTALL athena FROM aws.amazon.com;
LOAD athena FROM aws.amazon.com;

CREATE SECRET athena_creds
    (TYPE aws, PROVIDER credential_chain, REGION 'us-east-1', REFRESH 'auto');
ATTACH 'arn:aws:athena' AS ath
    (TYPE athena, Region 'us-east-1', WorkGroup 'my-duckdb-workgroup', Secret 'athena_creds');

-- local, on this machine
SELECT status, count(*), sum(amount) FROM iceberg_scan('/tmp/demo') GROUP BY ALL;
-- the same query, executed by Athena, results streamed back as Arrow
SELECT status, count(*), sum(amount) FROM ath.lake.orders GROUP BY ALL;
```

### What is and is not verified

- Verified in CI: DuckDB 1.5.6 with its `iceberg` extension reads both write
  modes and older snapshots correctly from the local export.
- Checked by hand: PyIceberg 0.12 loads the metadata and reads a copy-on-write
  table. PyIceberg does not implement equality deletes, so it cannot read a
  merge-on-read table.
- Not verified: the S3, Glue and Athena steps above. They follow the AWS
  documentation ([Athena powered by DuckDB](https://docs.aws.amazon.com/athena/latest/ug/use-duckdb.html))
  but have not been run against an AWS account.

Athena preview limits that matter here: no `MERGE INTO`, no time travel by
branch or tag name, and no Lake Formation-registered or cross-account tables.
icepack remains the only writer; treat the Iceberg table as read-only.
