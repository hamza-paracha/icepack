#!/usr/bin/env python3
"""Replay captured Debezium data and compare it to an independent Postgres export."""

import argparse
import csv
import hashlib
import json
import os
import platform
import signal
import subprocess
import tempfile
from pathlib import Path

import duckdb


TYPES = {
    "shop_id": "BIGINT",
    "id": "BIGINT",
    "day": "INTEGER",
    "amount": "BIGINT",
    "status": "VARCHAR",
    "currency": "VARCHAR",
    "note": "VARCHAR",
}
COLUMNS = ", ".join(TYPES)
STREAM = "capture"


class VerificationError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def version(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


def command(binary, warehouse, *args, fault=None):
    env = os.environ.copy()
    env.pop("ICEPACK_FAULT", None)
    limits = None
    if fault:
        import resource

        env["ICEPACK_FAULT"] = fault
        limits = resource.getrlimit(resource.RLIMIT_CORE)
        resource.setrlimit(resource.RLIMIT_CORE, (0, limits[1]))
    try:
        result = subprocess.run(
            [str(binary), "--warehouse", str(warehouse), *args],
            cwd=warehouse.parent,
            env=env,
            capture_output=True,
        )
    finally:
        if limits is not None:
            resource.setrlimit(resource.RLIMIT_CORE, limits)
    if fault:
        require(result.returncode == -signal.SIGABRT, "Ingest did not reach the requested fault point.")
        return None
    require(result.returncode == 0, f"Icepack {args[0]} failed (exit {result.returncode}).")
    return json.loads(result.stdout)


def published_files(warehouse, table):
    def object_path(relative):
        resolved = (warehouse / relative).resolve()
        require(resolved.is_relative_to(warehouse / "objects"), "Invalid published object path.")
        return resolved

    snapshot = table["snapshot"]
    require(snapshot and snapshot["spec"]["mode"] == "copy-on-write", "Expected a published COW snapshot.")
    require(table["delete_files"] == 0, "Unexpected equality deletes in a COW snapshot.")
    paths = []
    for manifest in json.loads(object_path(snapshot["manifest_list"]).read_text()):
        for file in json.loads(object_path(manifest["path"]).read_text())["files"]:
            require(file["content"] == "data", "Unexpected file type in the published snapshot.")
            paths.append(str(object_path(file["path"])))
    require(len(paths) == table["data_files"], "Published file counts disagree.")
    return paths


def compare_rows(warehouse, table, expected_csv):
    paths = published_files(warehouse, table)
    config = {"temp_directory": str(warehouse.parent / "duckdb-spill")}
    with duckdb.connect(config=config) as con:
        con.read_csv(
            str(expected_csv), header=True, auto_detect=False, delimiter=",",
            columns=TYPES, allow_quoted_nulls=False,
        ).create_view("expected")
        if paths:
            published = con.read_parquet(paths, union_by_name=True)
            # An all-null note has no inferred physical type yet.
            if "note" not in published.columns:
                published = published.project("*, NULL::VARCHAR AS note")
            published.create_view("published")
        else:
            con.execute("CREATE VIEW published AS SELECT * FROM expected WHERE false")
        rows, keys = con.execute(
            "SELECT count(*), count(DISTINCT (shop_id, id)) FROM expected"
        ).fetchone()
        require(rows == keys, "The Postgres export has duplicate keys.")
        missing, extra = con.execute(
            f"""
            SELECT
                (SELECT count(*) FROM (SELECT {COLUMNS} FROM expected
                    EXCEPT ALL SELECT {COLUMNS} FROM published)),
                (SELECT count(*) FROM (SELECT {COLUMNS} FROM published
                    EXCEPT ALL SELECT {COLUMNS} FROM expected))
            """
        ).fetchone()
    require(missing == extra == 0, f"Snapshot disagrees with Postgres: {missing} missing, {extra} extra rows.")
    return rows


def verify(binary, capture, postgres_csv, commit_every, check_recovery):
    inputs = (binary, capture, postgres_csv)
    versions = [version(path) for path in inputs]
    binary_hash, capture_hash, postgres_hash = (sha256(path) for path in inputs)
    with postgres_csv.open(encoding="utf-8", newline="") as handle:
        require(next(csv.reader(handle), None) == list(TYPES), f"Expected CSV header: {COLUMNS}.")
    args = (
        "run", "--format", "debezium", "--input", str(capture), "--stream", STREAM,
        "--mode", "cow", "--commit-every", str(commit_every),
    )
    with tempfile.TemporaryDirectory(prefix="icepack-capture-") as directory:
        root = Path(directory).resolve()
        clean = root / "clean"
        initial = command(binary, clean, *args)
        require(initial["received"] > 0, "The archive contained no row changes.")
        published = command(binary, clean, "inspect", "--verify")["table"]
        count = compare_rows(clean, published, postgres_csv)
        offset = initial["committed_offset"]
        require(
            published["snapshot"]["offset"] == offset
            and command(binary, clean, "checkpoints") == {f"file-debezium:{STREAM}": offset},
            "The snapshot and transport checkpoint disagree.",
        )
        replay = command(binary, clean, *args)
        require(
            replay["skipped_replay"] == initial["received"]
            and replay["commits"] == 0
            and replay["committed_offset"] == offset
            and command(binary, clean, "checkpoints") == {f"file-debezium:{STREAM}": offset}
            and command(binary, clean, "inspect")["table"] == published,
            "Replaying the original archive changed the published snapshot or checkpoint.",
        )
        prior_version = None
        if check_recovery:
            recovered = root / "recovered"
            fault_commit = 2 if initial["commits"] > 1 else 1
            command(binary, recovered, *args, fault=f"BeforePublish:{fault_commit}")
            prior = command(binary, recovered, "inspect", "--verify")["table"]["snapshot"]
            checkpoints = command(binary, recovered, "checkpoints")
            if fault_commit == 1:
                require(prior is None and checkpoints.get(f"file-debezium:{STREAM}", -1) == -1,
                        "The interrupted first commit was visible to readers.")
            else:
                require(prior and prior["version"] == 1 and prior["offset"] < offset
                        and checkpoints == {f"file-debezium:{STREAM}": prior["offset"]},
                        "The interrupted commit changed the previous snapshot or checkpoint.")
                prior_version = prior["version"]
            resumed = command(binary, recovered, *args)
            require(resumed["committed_offset"] == offset, "Recovery did not reach the original offset.")
            recovered_table = command(binary, recovered, "inspect", "--verify")["table"]
            require(recovered_table["snapshot"] and recovered_table["snapshot"]["offset"] == offset
                    and command(binary, recovered, "checkpoints") == {f"file-debezium:{STREAM}": offset},
                    "The recovered snapshot did not publish the final offset.")
            compare_rows(recovered, recovered_table, postgres_csv)

    require(versions == [version(path) for path in inputs], "An input or binary changed during verification.")
    return {
        "workload": "caller-supplied Debezium archive",
        "capture_sha256": capture_hash,
        "postgres_csv_sha256": postgres_hash,
        "icepack_binary_sha256": binary_hash,
        "platform": f"{platform.system()} {platform.machine()}",
        "commit_every": commit_every,
        "row_changes": initial["received"],
        "archive_offset": offset,
        "matched_postgres_rows": count,
        "archive_replay_commits": replay["commits"],
        "before_publish_recovery_verified": check_recovery,
        "snapshot_visible_after_abort": prior_version,
        "ingest_seconds": initial["elapsed_seconds"],
        "ingest_peak_rss_bytes": initial["peak_process_rss_bytes"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/icepack"))
    parser.add_argument("--capture", type=Path, required=True, help="Ordered schemaless Debezium NDJSON")
    parser.add_argument("--postgres-csv", type=Path, required=True, help="Independent Postgres snapshot")
    parser.add_argument("--commit-every", type=int, default=50_000)
    parser.add_argument(
        "--check-recovery", action="store_true", help="Abort a separate scratch ingest before publication",
    )
    args = parser.parse_args()
    if args.commit_every < 1:
        parser.error("--commit-every must be positive")
    try:
        report = verify(
            args.binary.resolve(), args.capture.resolve(), args.postgres_csv.resolve(),
            args.commit_every, args.check_recovery,
        )
    except VerificationError as error:
        raise SystemExit(str(error)) from None
    except (OSError, UnicodeError, ValueError, KeyError, TypeError, csv.Error, duckdb.Error):
        # A parse error can contain the input row. Keep failures safe to share.
        raise SystemExit("Could not verify the capture, CSV, or Icepack output; check their formats and paths.") from None
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
