#!/usr/bin/env python3
"""Fault injection against icepack consuming a real Kafka partition.

Each scenario starts a fresh warehouse, consumes a pre-filled topic of
Debezium envelopes and is killed or failed at one chosen point of a commit:

  kill    ICEPACK_FAULT=<Phase>:<n> aborts the writer the n-th time a commit
          reaches <Phase>: after a partition's Parquet data, after all data and
          manifests, after the snapshot, inside the catalog transaction after
          the head moves or after the Kafka offset and key state are written,
          and after that transaction commits but before the writer learns it
          did (a lost acknowledgement).
  eio     strace makes the n-th fsync/fdatasync return EIO.
  broker  the Kafka broker is paused or restarted mid-ingest.

The topic also carries producer retries: every DUP_EVERY records, the
previous DUP_SPAN records are sent again, as a producer that lost its acks
without idempotence would. After each fault the script checks the published
table against an independent replay of the topic prefix up to the committed
offset, then restarts the writer from its durable offset, consumes the rest
and checks the final table and the number of records the restart re-read.
"""

import argparse
import json
import os
import random
import signal
import subprocess
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BENCH = Path(__file__).resolve().parent
REPO = BENCH.parent
WORK = BENCH / "work" / "faults"
BROKERS = "127.0.0.1:9092"
TOPIC = "faults.payments"
COLUMNS = ["shop_id", "id", "day", "amount", "status", "currency", "note"]
SHOPS = 8
PHASES = ["AfterData", "AfterFiles", "BeforePublish", "AfterHead", "BeforeCommit", "AfterCommit"]
DUP_EVERY, DUP_SPAN = 2000, 100


def log(message):
    print(message, flush=True)


def workload(changes, seed):
    """Debezium envelopes with increasing LSNs, then producer retries mixed in."""
    rng = random.Random(seed)
    live, dead, next_id, lsn, out = {}, [], [0] * SHOPS, 1 << 32, []
    for _ in range(changes):
        lsn += rng.randrange(40, 400)
        roll = rng.random()
        if roll < 0.5 or not live:
            key = dead.pop(rng.randrange(len(dead))) if dead and rng.random() < 0.05 else None
            if key is None:
                shop = rng.randrange(SHOPS)
                key = (shop, next_id[shop])
                next_id[shop] += 1
            op, before = "c", None
        elif roll < 0.85:
            key = rng.choice(list(live))
            op, before = "u", live[key]
        else:
            key = rng.choice(list(live))
            op, before = "d", live.pop(key)
            dead.append(key)
        after = None if op == "d" else {
            "shop_id": key[0], "id": key[1], "day": 20000 + rng.randrange(7),
            "amount": rng.randrange(1, 10**7), "status": rng.choice(["pending", "settled"]),
            "currency": rng.choice(["CAD", "USD"]),
            "note": None if rng.random() < 0.3 else f"ref-{rng.getrandbits(32):08x}"}
        if after:
            live[key] = after
        out.append(json.dumps({"before": before, "after": after, "op": op, "ts_ms": 1,
                               "source": {"connector": "postgresql", "lsn": lsn}}))
    records = []
    for n, record in enumerate(out):
        records.append(record)
        if n and n % DUP_EVERY == 0:
            records.extend(out[n - DUP_SPAN + 1:n + 1])
    return records


def fill(records):
    admin = AdminClient({"bootstrap.servers": BROKERS})
    if TOPIC in admin.list_topics(timeout=10).topics:
        admin.delete_topics([TOPIC])[TOPIC].result()
        while TOPIC in admin.list_topics(timeout=10).topics:
            time.sleep(0.5)
    while True:
        try:
            admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result()
            break
        except Exception as error:  # deletion still settling
            if "already exists" not in str(error) and "marked for deletion" not in str(error):
                raise
            time.sleep(0.5)
    producer = Producer({"bootstrap.servers": BROKERS, "linger.ms": 20})
    for record in records:
        producer.produce(TOPIC, record.encode())
        producer.poll(0)
    assert producer.flush(60) == 0
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "faults-probe"})
    end = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)[1]
    consumer.close()
    assert end == len(records), (end, len(records))


class Replay:
    def __init__(self, records):
        self.records, self.applied, self.table, self.seen = records, -1, {}, {}

    def at(self, offset):
        assert offset >= self.applied
        while self.applied < offset:
            self.applied += 1
            envelope = json.loads(self.records[self.applied])
            image = envelope["after"] or envelope["before"]
            key, lsn = (image["shop_id"], image["id"]), envelope["source"]["lsn"]
            if lsn > self.seen.get(key, -1):
                self.seen[key] = lsn
                if envelope["op"] == "d":
                    self.table.pop(key, None)
                else:
                    self.table[key] = tuple(image[c] for c in COLUMNS)
        return sorted(self.table.values())


class Writer:
    def __init__(self, binary, root, mode, commit_every):
        self.binary, self.root, self.mode, self.commit_every = binary, root, mode, commit_every

    def cli(self, *args):
        return [str(self.binary), "--warehouse", str(self.root), *map(str, args)]

    def json(self, *args):
        return json.loads(subprocess.check_output(self.cli(*args)))

    def ingest(self, limit):
        return self.cli("kafka", "--brokers", BROKERS, "--topic", TOPIC, "--partition", 0,
                        "--cluster", "faults", "--format", "debezium", "--limit", limit,
                        "--max-latency-ms", 60000, "--mode", self.mode, "--buckets", 4,
                        "--commit-every", self.commit_every)

    def offset(self):
        if not (self.root / "catalog.sqlite").exists():
            return -1
        return next(iter(self.json("checkpoints").values()), -1)

    def rows(self):
        if self.offset() < 0:
            return []
        out = []
        for shop in range(SHOPS):
            lines = subprocess.check_output(self.cli("scan", "--shop", shop, "--rows"))
            out += [tuple(json.loads(l).get(c) for c in COLUMNS) for l in lines.splitlines()]
        assert len(out) == len({r[:2] for r in out}), "duplicate key in a snapshot"
        return sorted(out)

    def orphans(self):
        return len(self.json("gc")["orphans"]) if (self.root / "catalog.sqlite").exists() else 0


def wait_for_broker(timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "faults-probe"})
        try:
            consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=5)
            return
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(1)
        finally:
            consumer.close()


def check(writer, replay, offset):
    return writer.rows() == replay.at(offset)


def scenario(args, records, kind, point, nth, broker_action=None):
    root = WORK / f"{kind}-{point}-{nth}-{args.mode}"
    subprocess.run(["rm", "-rf", str(root)], check=True)
    writer = Writer(args.binary, root, args.mode, args.commit_every)
    total = len(records)
    replay = Replay(records)
    command, env = writer.ingest(total), None
    if kind == "kill":
        env = {**os.environ, "ICEPACK_FAULT": f"{point}:{nth}"}
    elif kind == "eio":
        command = ["strace", "-f", "-qq", "-o", "/dev/null", "-e", f"trace={point}",
                   "-e", f"inject={point}:error=EIO:when={nth}"] + command
    started = time.monotonic()
    process = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if kind == "broker":
        time.sleep(args.broker_after)
        if broker_action == "pause":
            subprocess.run(["docker", "pause", args.broker], check=True, capture_output=True)
            time.sleep(nth)
            subprocess.run(["docker", "unpause", args.broker], check=True, capture_output=True)
        else:
            subprocess.run(["docker", "restart", "-t", "0", args.broker], check=True,
                           capture_output=True)
    out, err = process.communicate(timeout=600)
    if kind == "broker":
        wait_for_broker()
    code = process.returncode
    offset = writer.offset()
    result = {
        "kind": kind, "point": point, "nth": nth, "mode": args.mode,
        "exit": code if code >= 0 else signal.Signals(-code).name,
        "error": err.decode().strip().splitlines()[-1][:160] if code and err.strip() else None,
        "seconds": round(time.monotonic() - started, 2),
        "offset_after_fault": offset,
        "orphans_after_fault": writer.orphans(),
        "prefix_matches": check(writer, replay, offset),
    }
    if kind == "kill" and point == "AfterCommit":
        # The writer died right after a durable commit it never acknowledged:
        # restart must resume after it, not apply it again.
        result["lost_ack_commit_visible"] = offset >= 0
    remaining = total - offset - 1
    restart = json.loads(subprocess.check_output(writer.ingest(remaining))) if remaining else {}
    gc = writer.json("gc", "--apply")["orphans"]
    writer.json("inspect", "--verify")
    result.update({
        "reread_after_restart": restart.get("received", 0),
        "skipped_replay_after_restart": restart.get("skipped_replay", 0),
        "final_offset": writer.offset(),
        "final_matches": check(writer, replay, total - 1),
        "orphans_removed": len(gc),
        "orphans_left": writer.orphans(),
    })
    return result


def fsync_count(args, records):
    root = WORK / "count"
    subprocess.run(["rm", "-rf", str(root)], check=True)
    writer = Writer(args.binary, root, args.mode, args.commit_every)
    trace = WORK / "count.strace"
    subprocess.run(["strace", "-f", "-qq", "-c", "-o", str(trace), "-e", "trace=fsync,fdatasync",
                    *writer.ingest(len(records))], check=True, stdout=subprocess.DEVNULL)
    counts = {}
    for line in trace.read_text().splitlines():
        parts = line.split()
        if parts and parts[-1] in ("fsync", "fdatasync"):
            counts[parts[-1]] = int(parts[3])
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", type=Path, default=REPO / "target/release/icepack")
    parser.add_argument("--changes", type=int, default=60000)
    parser.add_argument("--commit-every", type=int, default=5000)
    parser.add_argument("--mode", choices=["cow", "mor"], default="cow")
    parser.add_argument("--hits", default="1,2,5", help="which occurrence of a phase to kill at")
    parser.add_argument("--data-hits", default="1,40,120",
                        help="which written partition to kill after")
    parser.add_argument("--eio-points", type=int, default=8)
    parser.add_argument("--broker", default="icepack-kafka-1")
    parser.add_argument("--broker-after", type=float, default=0.5)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--skip-fill", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)

    records = workload(args.changes, args.seed)
    duplicates = len(records) - args.changes
    if not args.skip_fill:
        log(f"producing {len(records)} records ({duplicates} producer retries) to {TOPIC}")
        fill(records)

    results = []
    def run(*spec):
        result = scenario(args, records, *spec)
        results.append(result)
        log(json.dumps(result))

    for phase in PHASES:
        # AfterData fires once per written partition, about 28 times a commit here.
        hits = args.data_hits if phase == "AfterData" else args.hits
        for nth in map(int, hits.split(",")):
            run("kill", phase, nth)
    counts = fsync_count(args, records)
    log(f"syscalls in one clean run: {counts}")
    for call, count in counts.items():
        for k in sorted({max(1, count * i // args.eio_points) for i in range(args.eio_points)}):
            run("eio", call, k)
    run("broker", "pause", 5, "pause")
    run("broker", "restart", 0, "restart")

    passed = sum(r["prefix_matches"] and r["final_matches"] and r["orphans_left"] == 0
                 and r["final_offset"] == len(records) - 1 for r in results)
    summary = {
        "records": len(records), "producer_retries": duplicates, "mode": args.mode,
        "commit_every": args.commit_every, "scenarios": len(results), "passed": passed,
        "by_kind": dict(Counter(r["kind"] for r in results)),
        "lost_ack_runs": sum("lost_ack_commit_visible" in r for r in results),
        "lost_ack_reapplied": sum(r.get("lost_ack_commit_visible") is False for r in results),
        "skipped_replay_after_restart": sum(r["skipped_replay_after_restart"] for r in results),
        "fsync_calls_per_clean_run": counts,
    }
    log(json.dumps(summary))
    if args.out:
        args.out.write_text(json.dumps({"summary": summary, "scenarios": results}, indent=1) + "\n")


if __name__ == "__main__":
    main()
