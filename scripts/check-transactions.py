import argparse
import json
import subprocess
import tempfile
from pathlib import Path

import duckdb


REPO = Path(__file__).resolve().parents[1]


def expect(actual, expected):
    if actual != expected:
        raise SystemExit(f"expected {expected!r}, got {actual!r}")


def snapshot_rows(warehouse, snapshot):
    expect(snapshot["spec"]["mode"], "copy-on-write")

    def load(relative):
        return json.loads((warehouse / relative).read_text(encoding="utf-8"))

    files = []
    for ref in load(snapshot["manifest_list"]):
        for file in load(ref["path"])["files"]:
            expect(file["content"], "data")
            files.append(str(warehouse / file["path"]))

    with duckdb.connect() as con:
        con.read_parquet(files).create_view("snapshot")
        con.execute(
            """
            CREATE VIEW legs AS
            SELECT shop_id AS account_id, id AS entry_id, amount AS amount_cents,
                   CAST(note AS BIGINT) AS account_seq, currency, status,
                   log_file, log_pos, event_index
            FROM snapshot
            """
        )
        expect(
            con.execute(
                """
                SELECT entry_id, SUM(amount_cents) AS net_cents
                FROM legs
                GROUP BY entry_id
                HAVING COUNT(*) <> 2 OR COUNT(DISTINCT account_id) <> 2
                    OR COUNT(DISTINCT currency) <> 1
                    OR MIN(amount_cents) >= 0 OR net_cents <> 0
                """
            ).fetchall(),
            [],
        )
        expect(
            con.execute(
                """
                WITH ordered AS (
                    SELECT account_id, entry_id, account_seq,
                           LAG(account_seq) OVER (
                               PARTITION BY account_id
                               ORDER BY log_file, log_pos, event_index
                           ) AS previous_seq
                    FROM legs
                )
                SELECT account_id, entry_id, account_seq, previous_seq
                FROM ordered
                WHERE account_seq IS NULL OR account_seq <= previous_seq
                """
            ).fetchall(),
            [],
        )
        result = con.execute(
            """
            SELECT entry_id, account_id, account_seq, amount_cents, currency, status
            FROM legs
            ORDER BY entry_id, account_id
            """
        )
        return [column[0] for column in result.description], result.fetchall()


def main():
    parser = argparse.ArgumentParser(description="Check a transaction CDC replay with DuckDB.")
    parser.add_argument(
        "binary", nargs="?", type=Path, default=REPO / "target/debug/icepack"
    )
    binary = parser.parse_args().binary.resolve()

    with tempfile.TemporaryDirectory(prefix="icepack-transactions-") as directory:
        warehouse = Path(directory)

        def icepack(*args):
            return json.loads(
                subprocess.check_output([binary, "--warehouse", warehouse, *args])
            )

        ingest = (
            "run",
            "--input", REPO / "examples/transactions.ndjson",
            "--stream", "transactions-demo",
            "--mode", "cow",
            "--commit-every", "4",
        )
        first = icepack(*ingest)
        expect(
            (first["received"], first["commits"], first["committed_offset"]), (12, 3, 11)
        )
        snapshot = icepack("inspect")["table"]["snapshot"]
        for version in range(1, snapshot["version"]):
            prior = icepack("inspect", "--snapshot", str(version))["table"]["snapshot"]
            snapshot_rows(warehouse, prior)
        columns, rows = snapshot_rows(warehouse, snapshot)
        expect(rows, [
            (1001, 101, 1, 12500, "CAD", "settled"),
            (1001, 202, 1, -12500, "CAD", "settled"),
            (1003, 101, 3, -750, "CAD", "settled"),
            (1003, 202, 3, 750, "CAD", "settled"),
        ])
        print("DuckDB committed rows:", json.dumps([dict(zip(columns, row)) for row in rows]))
        print(f"Verified balanced entries and account order in {snapshot['version']} snapshots")

        replay = icepack(*ingest)
        expect(
            (replay["received"], replay["skipped_replay"], replay["commits"]), (0, 12, 0)
        )
        expect(icepack("inspect")["table"]["snapshot"], snapshot)
        print(
            f"Replay: skipped {replay['skipped_replay']} events, "
            f"published {replay['commits']} snapshots"
        )


if __name__ == "__main__":
    main()
