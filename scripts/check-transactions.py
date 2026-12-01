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
        result = con.execute(
            """
            SELECT shop_id AS account_id, id AS txn_id, amount AS amount_cents,
                   currency, status
            FROM read_parquet(?)
            ORDER BY account_id, txn_id
            """,
            [files],
        )
        columns = [column[0] for column in result.description]
        return [dict(zip(columns, row)) for row in result.fetchall()]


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
            "--commit-every", "2",
        )
        first = icepack(*ingest)
        expect(
            (first["received"], first["commits"], first["committed_offset"]), (5, 3, 4)
        )
        snapshot = icepack("inspect")["table"]["snapshot"]
        rows = snapshot_rows(warehouse, snapshot)
        expect(rows, [{
            "account_id": 101,
            "txn_id": 1001,
            "amount_cents": 12500,
            "currency": "CAD",
            "status": "settled",
        }])
        print("DuckDB committed rows:", json.dumps(rows))

        replay = icepack(*ingest)
        expect(
            (replay["received"], replay["skipped_replay"], replay["commits"]), (0, 5, 0)
        )
        expect(icepack("inspect")["table"]["snapshot"], snapshot)
        print(
            f"Replay: skipped {replay['skipped_replay']} events, "
            f"published {replay['commits']} snapshots"
        )


if __name__ == "__main__":
    main()
