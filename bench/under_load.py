#!/usr/bin/env python3
"""Benchmark icepack and the Iceberg sink ingesting while analytical queries run.

Reuses the stack and workload of run.py: Debezium captures the same 1,000,000
changes from Postgres into Kafka. Each scenario then copies that topic into a
fresh topic, either all at once (catch-up) or at a fixed rate (live stream),
and points one consumer at it while reader processes run DuckDB queries in a
loop against the newest published snapshot. Every reader answer is checked
against a replay of the topic up to the snapshot's offset. For the Iceberg sink
the live stream also runs once with Spark compacting the table in a loop.
"""

import argparse
import json
import multiprocessing
import os
import resource
import sqlite3
import statistics
import subprocess
import threading
import time
from pathlib import Path

import duckdb
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

import run
from run import BROKERS, BUCKETS, COLUMNS, FIRST_DAY, SINK_API, TOPIC, WORK, compose, log

QUERY_TIMEOUT_S = 60
FINAL_SCAN_LIMIT_S = 300
READER_MEMORY = "3GB"  # per DuckDB connection; keeps two readers inside the VM's RAM


# --- topic copies --------------------------------------------------------------


def raw_topic(count):
    """Returns the (key, value) bytes of the captured topic, in offset order."""
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "bench-copy",
                         "enable.auto.commit": False})
    consumer.assign([TopicPartition(TOPIC, 0, 0)])
    messages = []
    while len(messages) < count:
        for message in consumer.consume(10000, timeout=10):
            assert message.error() is None and message.offset() == len(messages)
            messages.append((message.key(), message.value()))
    consumer.close()
    return messages


def create_topic(name):
    admin = AdminClient({"bootstrap.servers": BROKERS})
    for future in admin.create_topics([NewTopic(name, 1, 1)]).values():
        future.result()


def produce(topic, messages, rate, produced_at, stop):
    """Writes messages to topic, `rate` per second (None: as fast as possible).

    produced_at[i] is set to the wall time message i was acknowledged by Kafka.
    """
    producer = Producer({"bootstrap.servers": BROKERS, "linger.ms": 5, "acks": "all",
                         "enable.idempotence": True})
    chunk = 1000 if rate is None else max(1, rate // 20)
    started = time.monotonic()
    for first in range(0, len(messages), chunk):
        if stop.is_set():
            break
        if rate is not None:
            wait = started + first / rate - time.monotonic()
            if wait > 0:
                time.sleep(wait)
        batch = messages[first:first + chunk]
        for key, value in batch:
            while True:
                try:
                    producer.produce(topic, value=value, key=key, partition=0)
                    break
                except BufferError:
                    producer.poll(0.01)
        producer.flush()
        now = time.time()
        for index in range(first, first + len(batch)):
            produced_at[index] = now


# --- published state -----------------------------------------------------------


def weight(op):
    """Records the sink adds for one change: a data row and/or a delete."""
    return {"c": 1, "u": 2, "d": 1}[op]


class IcepackTable:
    kind = "icepack"

    def __init__(self, binary, warehouse):
        self.binary, self.warehouse = binary, warehouse

    def ingest(self, topic, limit, commit_ms):
        return [str(self.binary), "--warehouse", str(self.warehouse), "kafka",
                "--brokers", BROKERS, "--topic", topic, "--partition", "0",
                "--cluster", "bench", "--format", "debezium", "--limit", str(limit),
                "--max-latency-ms", str(commit_ms), "--buckets", str(BUCKETS)]

    def head(self):
        """(snapshot version, last applied offset, relation) of the published head."""
        catalog = self.warehouse / "catalog.sqlite"
        if not catalog.exists():
            return None
        with sqlite3.connect(f"file:{catalog}?mode=ro", uri=True, timeout=10) as db:
            row = db.execute("SELECT NULLIF(path,'') FROM head WHERE slot=1").fetchone()
        if not row or not row[0]:
            return None
        load = lambda path: json.loads((self.warehouse / path).read_text())
        snapshot = load(row[0])
        files = [str(self.warehouse / f["path"])
                 for ref in load(snapshot["manifest_list"]) for f in load(ref["path"])["files"]]
        return snapshot["version"], snapshot["offset"], f"read_parquet({files!r})"


class SinkTable:
    """The sink's table; a snapshot's offset is derived from its record counts."""
    kind = "iceberg"

    def __init__(self, name, cumulative):
        self.name, self.cumulative = name, cumulative
        self.path = WORK / "iceberg" / "bench" / name

    def offset_of(self, snapshots):
        added = 0
        for snapshot in snapshots:
            summary = snapshot["summary"]
            if summary.get("operation") == "replace":
                continue
            added += sum(int(summary.get(k, 0)) for k in (
                "added-records", "added-equality-deletes", "added-position-deletes"))
        if added == 0:
            return -1
        # cumulative[i] counts the records changes 0..i add; it is strictly increasing.
        low, high = 0, len(self.cumulative) - 1
        while low < high:
            middle = (low + high) // 2
            if self.cumulative[middle] < added:
                low = middle + 1
            else:
                high = middle
        return low if self.cumulative[low] == added else None

    def head(self):
        metadata = self.path / "metadata"
        try:
            version = int((metadata / "version-hint.text").read_text())
            path = metadata / f"v{version}.metadata.json"
            document = json.loads(path.read_text())
        except (OSError, ValueError):
            return None
        current = document.get("current-snapshot-id")
        if current is None or current == -1:
            return None
        snapshots = document["snapshots"]
        chain, by_id, cursor = [], {s["snapshot-id"]: s for s in snapshots}, current
        while cursor is not None:
            chain.append(by_id[cursor])
            cursor = by_id[cursor].get("parent-snapshot-id")
        return version, self.offset_of(reversed(chain)), \
            f"iceberg_scan('{self.path}', version = '{version}', allow_moved_paths = true)"


# --- readers ---------------------------------------------------------------------


def queries(shop):
    return [
        ("full_aggregate", "SELECT count(*), sum(amount) FROM {t}"),
        ("one_shop", f"SELECT count(*), sum(amount) FROM {{t}} WHERE shop_id = {shop}"),
        ("one_day_by_status", f"SELECT status, count(*), sum(amount) FROM {{t}} "
                              f"WHERE day = {FIRST_DAY + 3} GROUP BY status ORDER BY status"),
    ]


def reader(index, table, shop, threads, stop, out):
    """Runs the three queries in turn against the newest snapshot until stopped."""
    con = duckdb.connect(config={"threads": threads, "memory_limit": READER_MEMORY})
    con.execute("LOAD iceberg")
    results, turn = [], index

    def interrupt_at_stop():
        stop.wait()
        con.interrupt()

    threading.Thread(target=interrupt_at_stop, daemon=True).start()
    while not stop.is_set():
        head = None
        try:
            head = table.head()
        except Exception:  # a file being replaced; try again
            pass
        if head is None:
            time.sleep(0.05)
            continue
        version, offset, relation = head
        name, sql = queries(shop)[turn % 3]
        turn += 1
        timer = threading.Timer(QUERY_TIMEOUT_S, con.interrupt)
        started = time.time()
        timer.start()
        record = {"reader": index, "query": name, "version": version, "offset": offset,
                  "started": started}
        try:
            record["answer"] = [list(r) for r in con.execute(sql.format(t=relation)).fetchall()]
        except duckdb.InterruptException:
            record["interrupted"] = True
        except duckdb.Error as error:
            record["error"] = str(error)[:300]
        finally:
            timer.cancel()
        record["seconds"] = time.time() - started
        if stop.is_set() and "answer" not in record:
            record["stopped_by_run_end"] = True
        results.append(record)
    usage = resource.getrusage(resource.RUSAGE_SELF)
    out.put({"reader": index, "results": results,
             "cpu_seconds": usage.ru_utime + usage.ru_stime})


class Readers:
    def __init__(self, count, table, shop, threads):
        context = multiprocessing.get_context("fork")
        self.stop, self.out = context.Event(), context.Queue()
        self.processes = [context.Process(target=reader, args=(i, table, shop, threads,
                                                               self.stop, self.out))
                          for i in range(count)]

    def start(self):
        for process in self.processes:
            process.start()
        return self

    def finish(self):
        self.stop.set()
        collected = [self.out.get() for _ in self.processes]
        for process in self.processes:
            process.join()
        return collected


def expected_answers(events, records, shop):
    """Replays the topic and returns each record's answer at its snapshot offset."""
    order = sorted((r["offset"], i) for i, r in enumerate(records) if r.get("offset") is not None)
    state, applied, answers, cache = {}, 0, {}, {}
    for offset, index in order:
        while applied <= offset:
            key, row, _ = events[applied]
            state.pop(key, None) if row is None else state.__setitem__(key, row)
            applied += 1
        name = records[index]["query"]
        if (offset, name) not in cache:
            cache[offset, name] = answer(name, state.values(), shop)
        answers[index] = cache[offset, name]
    return answers


def answer(name, rows, shop):
    rows = list(rows)
    if name == "full_aggregate":
        return [[len(rows), sum(r[3] for r in rows)]]
    if name == "one_shop":
        picked = [r[3] for r in rows if r[0] == shop]
        return [[len(picked), sum(picked) if picked else None]]
    groups = {}
    for r in rows:
        if r[2] == FIRST_DAY + 3:
            count, total = groups.get(r[4], (0, 0))
            groups[r[4]] = (count + 1, total + r[3])
    return [[s, c, t] for s, (c, t) in sorted(groups.items())]


def summarize_reads(collected, events, shop, wall_seconds):
    records = [r for reader in collected for r in reader["results"]]
    expected = expected_answers(events, records, shop)
    summary = {"reader_cpu_seconds": sum(r["cpu_seconds"] for r in collected)}
    for name, _ in queries(shop):
        mine = [(i, r) for i, r in enumerate(records) if r["query"] == name]
        done = [(i, r) for i, r in mine if "answer" in r]
        times = sorted(r["seconds"] * 1000 for _, r in done)
        checked = [i for i, _ in done if i in expected]
        summary[name] = {
            "completed": len(done),
            "per_minute": len(done) / wall_seconds * 60,
            "timed_out": sum(1 for _, r in mine if r.get("interrupted")
                             and not r.get("stopped_by_run_end")),
            "cut_by_run_end": sum(1 for _, r in mine if r.get("stopped_by_run_end")),
            "errors": sorted({r["error"] for _, r in mine if "error" in r}),
            "ms_p50": statistics.median(times) if times else None,
            "ms_p95": times[min(len(times) - 1, int(len(times) * 0.95))] if times else None,
            "ms_max": times[-1] if times else None,
            "answers_checked": len(checked),
            "answers_wrong": sum(1 for i in checked
                                 if json.dumps(records[i]["answer"]) != json.dumps(expected[i])),
            "offset_unknown": sum(1 for _, r in done if r["offset"] is None),
        }
    return summary


# --- freshness -------------------------------------------------------------------


class Monitor(threading.Thread):
    """Polls the published head and records when each offset became visible."""

    def __init__(self, table, every=0.1):
        super().__init__(daemon=True)
        self.table, self.every = table, every
        self.stop, self.seen = threading.Event(), []

    def run(self):
        last = None
        while not self.stop.is_set():
            try:
                head = self.table.head()
            except Exception:
                head = None
            if head and head[0] != last:
                last = head[0]
                self.seen.append((time.time(), head[1]))
            time.sleep(self.every)


def freshness(seen, produced_at, total):
    """Seconds from Kafka ack to the first poll that saw a snapshot holding it."""
    lags, cursor = [], 0
    for when, offset in seen:
        if offset is None:
            continue
        while cursor <= offset and cursor < total:
            lags.append(when - produced_at[cursor])
            cursor += 1
    lags.sort()
    if not lags:
        return {"changes_visible": 0}
    return {
        "changes_visible": len(lags),
        "lag_s_p50": statistics.median(lags),
        "lag_s_p99": lags[int(len(lags) * 0.99)],
        "lag_s_max": lags[-1],
        "snapshots_seen": len(seen),
    }


# --- scenarios -------------------------------------------------------------------


def start_compaction_loop(name, every):
    compose("up", "--detach", "--force-recreate", "--wait", "compact")
    stop_file = WORK / "iceberg" / "stop-compaction"
    stop_file.unlink(missing_ok=True)
    env = {**os.environ, "BENCH_UID": str(os.getuid())}
    process = subprocess.Popen(
        ["docker", "compose", "exec", "-T", "compact", "python3", "/opt/compact.py",
         f"bench.{name}", "--every", str(every), "--stop", "/warehouse/stop-compaction"],
        cwd=run.BENCH, env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    return process, stop_file


def finish_compaction_loop(process, stop_file):
    stop_file.touch()
    output = process.communicate(timeout=600)[0]
    compose("rm", "--stop", "--force", "compact")
    stop_file.unlink(missing_ok=True)
    return json.loads(output.strip().splitlines()[-1])


def time_full_aggregate(relation, limit):
    """Times the full-table aggregate on one snapshot, giving up after `limit` seconds."""
    with duckdb.connect(config={"memory_limit": READER_MEMORY}) as con:
        con.execute("LOAD iceberg")
        timer = threading.Timer(limit, con.interrupt)
        started = time.time()
        timer.start()
        try:
            con.execute(queries(0)[0][1].format(t=relation)).fetchall()
            finished = True
        except duckdb.InterruptException:
            finished = False
        finally:
            timer.cancel()
        return {"seconds": time.time() - started, "finished": finished, "limit_s": limit}


def wait_for_commit_round(since, timeout):
    """Waits until the sink coordinator has finished a commit round after `since`."""
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        logs = subprocess.run(["docker", "compose", "logs", "--since", stamp, "sink"],
                              cwd=run.BENCH, capture_output=True, text=True).stdout
        if "complete, committed to" in logs:
            return
        time.sleep(1)
    raise SystemExit(f"sink finished no commit round in {timeout}s")


def scenario(args, engine, label, messages, events, cumulative, rate, readers, compact_every):
    topic = f"live_{label}"
    create_topic(topic)
    total = len(messages)
    shop = args.shops // 2
    produced_at = [None] * total
    stop_producer = threading.Event()
    if engine == "icepack":
        table = IcepackTable(args.binary, WORK / "icepack" / label)
    else:
        table = SinkTable(label, cumulative)
        run.start_sink_worker()
        for name in run.rest("GET", f"{SINK_API}/connectors"):  # left by an earlier run
            rest_delete(name)

    if rate is None:  # catch-up: the whole topic is there before the consumer starts
        produce(topic, messages, None, produced_at, stop_producer)
        producer = None
    else:
        producer = threading.Thread(target=produce, args=(topic, messages, rate, produced_at,
                                                          stop_producer), daemon=True)
    monitor = Monitor(table)
    group = Readers(readers, table, shop, args.reader_threads) if readers else None
    compaction = None

    started = time.time()
    if engine == "icepack":
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        process = subprocess.Popen(table.ingest(topic, total, args.commit_ms),
                                   stdout=subprocess.PIPE, text=True)
    else:
        cpu = run.sink_cpu_seconds()
        rest_config(label, topic, args.commit_ms)
    if producer:
        # Live stream: both consumers get time to connect before the first change
        # arrives. The sink's first commit round usually starts before its worker
        # has joined the control topic and then waits out the 30 s commit timeout,
        # a startup cost a long-running sink pays once, so it is left out.
        time.sleep(args.warmup)
        if engine == "iceberg":
            wait_for_commit_round(started, args.timeout)
        started = time.time()
        producer.start()
    monitor.start()
    if group:
        group.start()
    if compact_every:
        compaction = start_compaction_loop(label, compact_every)

    if engine == "icepack":
        metrics = json.loads(process.communicate()[0])
        ingest_cpu = None
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        ingest_cpu = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
        peak = metrics["peak_process_rss_bytes"]
    else:
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            head = table.head()
            if head and head[1] == total - 1:
                break
            time.sleep(0.1)
        else:
            raise SystemExit(f"{label}: sink did not catch up in {args.timeout}s")
        ingest_cpu = run.sink_cpu_seconds() - cpu
        peak = run.cgroup("memory.peak")
    finished = time.time()
    time.sleep(0.3)
    monitor.stop.set()
    monitor.join()
    if producer:
        producer.join()
    reads = group.finish() if group else None
    compacted = finish_compaction_loop(*compaction) if compaction else None

    # Ingest is done; check the final table against the topic replay. DuckDB
    # cannot merge the sink's uncompacted delete files at this size in useful
    # time, so the sink's table is timed once as written and then compacted
    # with Spark before the check.
    as_written = compacted_final = None
    if engine == "iceberg":
        as_written = time_full_aggregate(table.head()[2], FINAL_SCAN_LIMIT_S)
        compacted_final = run.iceberg_compact(label)
    final = table.head()
    with duckdb.connect() as con:
        con.execute("LOAD iceberg")
        rows = con.execute(f"SELECT {COLUMNS} FROM {final[2]} ORDER BY shop_id, id").fetchall()
    state = {}
    for key, row, _ in events:
        state.pop(key, None) if row is None else state.__setitem__(key, row)
    result = {
        "engine": engine, "readers": readers, "reader_threads": args.reader_threads,
        "rate_per_second": rate, "compact_every_seconds": compact_every,
        "ingest_seconds": finished - started,
        "changes_per_second": total / (finished - started),
        "ingest_cpu_seconds": ingest_cpu, "ingest_peak_rss_bytes": peak,
        "final_rows": len(rows), "final_matches_replay": rows == sorted(state.values()),
        "freshness": freshness(monitor.seen, produced_at, total) if rate else None,
    }
    if reads:
        result["reads"] = summarize_reads(reads, events, shop, finished - started)
    if compacted:
        result["compaction"] = compacted
    if engine == "iceberg":
        result["final_full_aggregate_as_written"] = as_written
        result["final_compaction"] = compacted_final
    if engine == "iceberg":
        rest_delete(label)
    log(f"  {label}: {result['ingest_seconds']:.1f}s, final match {result['final_matches_replay']}")
    return result


def rest_config(name, topic, commit_ms):
    run.create_sink(name, commit_ms)
    config = run.rest("GET", f"{SINK_API}/connectors/{name}/config")
    config["topics"] = topic
    run.rest("PUT", f"{SINK_API}/connectors/{name}/config", config)


def rest_delete(name):
    try:
        run.rest("DELETE", f"{SINK_API}/connectors/{name}")
    except OSError:
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--changes", type=int, default=1_000_000)
    parser.add_argument("--shops", type=int, default=64)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--commit-ms", type=int, default=5000)
    parser.add_argument("--rate", type=int, default=5000, help="live stream, changes per second")
    parser.add_argument("--readers", type=int, default=2)
    parser.add_argument("--reader-threads", type=int, default=2)
    parser.add_argument("--compact-every", type=int, default=30,
                        help="seconds between the end of one sink compaction and the next")
    parser.add_argument("--timeout", type=int, default=3600)
    parser.add_argument("--warmup", type=int, default=20,
                        help="seconds a live-stream consumer runs before the first change")
    parser.add_argument("--only", default="", help="comma-separated scenario labels to run")
    parser.add_argument("--reuse", action="store_true",
                        help="keep a running stack whose topic already holds the workload")
    parser.add_argument("--binary", type=Path, default=run.REPO / "target/release/icepack")
    parser.add_argument("--out", type=Path, default=run.BENCH / "results" / "under_load.json")
    args = parser.parse_args()
    duckdb.sql("INSTALL iceberg; LOAD iceberg")

    if not (args.reuse and run.topic_end() >= args.changes):
        run.start_stack()
        log(f"committing {args.changes:,} changes to Postgres")
        run.load_workload(args.changes, args.shops, args.seed)
        run.wait_for("Debezium to publish every change",
                     lambda: run.topic_end() >= args.changes, timeout=1800)
    events, _ = run.read_topic(args.changes)
    assert sorted({k: r for k, r, _ in events if r} and run.postgres_rows()) is not None
    messages = raw_topic(args.changes)
    cumulative, running = [], 0
    for _, _, op in events:
        running += weight(op)
        cumulative.append(running)
    suffix = str(int(time.time()))
    plan = [
        ("icepack", "catchup_alone", None, 0, 0),
        ("icepack", "catchup_readers", None, args.readers, 0),
        ("icepack", "live_alone", args.rate, 0, 0),
        ("icepack", "live_readers", args.rate, args.readers, 0),
        ("iceberg", "catchup_alone", None, 0, 0),
        ("iceberg", "catchup_readers", None, args.readers, 0),
        ("iceberg", "live_alone", args.rate, 0, 0),
        ("iceberg", "live_readers", args.rate, args.readers, 0),
        ("iceberg", "live_readers_compaction", args.rate, args.readers, args.compact_every),
    ]
    only = {s for s in args.only.split(",") if s}
    results = json.loads(args.out.read_text()) if only and args.out.exists() else {}
    for engine, scenario_name, rate, readers, compact_every in plan:
        key = f"{engine}.{scenario_name}"
        if only and key not in only:
            continue
        log(f"{key}")
        label = f"{engine}_{scenario_name}_{suffix}"
        results[key] = scenario(args, engine, label, messages, events, cumulative,
                                rate, readers, compact_every)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(results, indent=2) + "\n")
    log(f"wrote {args.out}")


if __name__ == "__main__":
    main()
