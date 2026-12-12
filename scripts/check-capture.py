"""Exercise the capture verifier with a small fixture, not a recorded workload."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path


def row(key, amount, note=None):
    return dict(shop_id=3, id=key, day=20000, amount=amount,
                status="settled", currency="CAD", note=note)


def change(lsn, op, before=None, after=None):
    return dict(before=before, after=after, source={"lsn": lsn}, op=op)


with tempfile.TemporaryDirectory(prefix="icepack-capture-fixture-") as directory:
    root = Path(directory)
    capture, expected = root / "changes.ndjson", root / "expected.csv"
    original, deleted = row(1, 100), row(2, 200)
    changes = [
        change(1, "r", after=original),
        change(2, "r", after=deleted),
        change(4, "u", before=original, after=row(1, 5_000_000_000, "")),
        change(5, "d", before=deleted),
        None,
        change(3, "u", before=deleted, after=row(2, 300)),
        change(6, "c", after=row(3, 600)),
        None,
    ]
    capture.write_text("".join(json.dumps(event) + "\n" for event in changes))
    correct = (
        "shop_id,id,day,amount,status,currency,note\n"
        '3,1,20000,5000000000,settled,CAD,""\n'
        "3,3,20000,600,settled,CAD,\n"
    )
    expected.write_text(correct)
    cmd = [
        sys.executable, str(Path(__file__).with_name("verify-capture.py")),
        "--capture", str(capture), "--postgres-csv", str(expected),
        "--commit-every", "2", "--check-recovery",
    ]
    result = subprocess.run(cmd, check=True, capture_output=True)
    report = json.loads(result.stdout)
    assert report["archive_offset"] == report["row_changes"] == 6, report
    assert report["matched_postgres_rows"] == 2 and report["archive_replay_commits"] == 0, report
    assert report["before_publish_recovery_verified"] and report["snapshot_visible_after_abort"] == 1, report

    expected.write_text(correct.replace("5000000000", "-1"))
    result = subprocess.run(cmd, capture_output=True, text=True)
    assert result.returncode != 0 and not result.stdout, result
    assert "1 missing, 1 extra rows" in result.stderr, result

    # A capture with no non-null notes must still distinguish NULL from "".
    changes[2]["after"]["note"] = None
    capture.write_text("".join(json.dumps(event) + "\n" for event in changes))
    expected.write_text(correct.replace('CAD,""', 'CAD,'))
    result = subprocess.run(cmd, check=True, capture_output=True)
    assert json.loads(result.stdout)["matched_postgres_rows"] == 2
    expected.write_text(correct)
    result = subprocess.run(cmd, capture_output=True, text=True)
    assert result.returncode != 0 and "1 missing, 1 extra rows" in result.stderr, result
    print("Verified archive parsing, row comparison, no-op replay, and interrupted commit recovery.")
