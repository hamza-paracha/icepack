#!/usr/bin/env python3
"""Checks that DuckDB reads the exported Iceberg table exactly as icepack does."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import duckdb

COLUMNS = "shop_id, id, log_file, log_pos, event_index, amount, status, currency, note"


def expect(actual, expected, what):
    if actual != expected:
        raise SystemExit(f"{what}: expected {expected!r}, got {actual!r}")


def icepack_rows(table, shops, snapshot):
    rows = []
    for shop in shops:
        out = subprocess.run(
            [*table, "scan", "--shop", str(shop), "--snapshot", str(snapshot), "--rows"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        for e in map(json.loads, out.splitlines()):
            seq = e["seq"]
            rows.append(
                (e["shop_id"], e["id"], seq["file"], seq["pos"], seq["index"],
                 e["amount"], e["status"], e["currency"], e.get("note"))
            )
    return sorted(rows)


def check(binary, mode, root):
    warehouse = root / mode
    table = [binary, "--warehouse", str(warehouse)]
    subprocess.run(
        [*table, "simulate", "--events", "3000", "--keys", "400", "--drift-at", "1200",
         "--mode", mode, "--commit-every", "500"],
        check=True,
        capture_output=True,
    )
    export = json.loads(subprocess.run([*table, "iceberg"], check=True, capture_output=True).stdout)
    expect(export["snapshots"], 6, "exported snapshots")
    expect(export["delete_files"] > 0, mode == "mor", "equality deletes present")

    with duckdb.connect() as con:
        con.execute("INSTALL iceberg; LOAD iceberg")
        # The same table through the directory and through the metadata file
        # that a catalog such as AWS Glue would point at.
        by_dir = f"iceberg_scan('{warehouse}')"
        by_file = f"iceberg_scan('{export['metadata_location']}')"
        expect(
            con.sql(f"SELECT snapshot_id FROM iceberg_snapshots('{warehouse}') ORDER BY 1").fetchall(),
            [(v,) for v in range(1, 7)],
            "snapshot history",
        )
        shops = [s for (s,) in con.sql(f"SELECT DISTINCT shop_id FROM {by_dir}").fetchall()]
        live = icepack_rows(table, range(max(shops) + 1), 6)
        if not live or all(row[-1] is None for row in live):
            raise SystemExit("workload did not exercise the evolved schema")
        for source in (by_dir, by_file):
            got = con.sql(f"SELECT {COLUMNS} FROM {source} ORDER BY ALL").fetchall()
            expect(got, live, f"{mode} rows from {source}")
        expect(
            con.sql(f"SELECT count(*), count(DISTINCT (shop_id, id)) FROM {by_dir}").fetchone(),
            (len(live), len(live)),
            "one row per key",
        )
        # Time travel must hide files and deletes committed later.
        old = f"iceberg_scan('{warehouse}', snapshot_from_id => 3)"
        got = con.sql(f"SELECT {COLUMNS} FROM {old} ORDER BY ALL").fetchall()
        expect(got, icepack_rows(table, range(max(shops) + 1), 3), f"{mode} snapshot 3")
        expect(got != live, True, "snapshots differ")
    print(json.dumps({"mode": mode, "live_rows": len(live), **export}))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", nargs="?", default="target/debug/icepack")
    binary = str(Path(parser.parse_args().binary).resolve())
    with tempfile.TemporaryDirectory(prefix="icepack-iceberg.") as tmp:
        for mode in ("cow", "mor"):
            check(binary, mode, Path(tmp))


if __name__ == "__main__":
    main()
