#!/usr/bin/env python3
"""Benchmark icepack against the Debezium + Kafka Connect Iceberg sink.

Both consumers read the same Kafka topic of Debezium change events captured
from one Postgres table. The script loads the workload, times each consumer
catching up from offset zero, compares both tables with Postgres row for row,
and then repeatedly kills each consumer mid-ingest to check what it leaves
behind. The repository README describes the method and its limits.
"""

import argparse
import hashlib
import json
import os
import platform
import random
import resource
import shutil
import signal
import statistics
import subprocess
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

import duckdb
import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition

BENCH = Path(__file__).resolve().parent
REPO = BENCH.parent
WORK = BENCH / "work"
PLUGIN = "iceberg-kafka-connect-runtime-hive-0.6.19"
PLUGIN_URL = (
    "https://github.com/databricks/iceberg-kafka-connect/releases/download/"
    f"v0.6.19/{PLUGIN}.zip"
)
SPARK_RUNTIME = "iceberg-spark-runtime-3.5_2.12-1.10.1.jar"
SPARK_RUNTIME_URL = (
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/"
    f"1.10.1/{SPARK_RUNTIME}"
)
BROKERS = "127.0.0.1:9092"
TOPIC = "cdc.public.payments"
POSTGRES = "host=127.0.0.1 port=5433 user=bench password=bench dbname=bench"
SOURCE_API = "http://127.0.0.1:8083"
SINK_API = "http://127.0.0.1:8084"
COLUMNS = "shop_id, id, day, amount, status, currency, note"
BUCKETS = 8
DAYS = 7
FIRST_DAY = 20000
STATUSES = ["pending", "settled", "refunded", "failed"]
CURRENCIES = ["CAD", "USD", "EUR"]


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def compose(*args, check=True):
    env = {**os.environ, "BENCH_UID": str(os.getuid())}
    return subprocess.run(
        ["docker", "compose", *args], cwd=BENCH, env=env, check=check,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    ).stdout


def rest(method, url, body=None):
    request = urllib.request.Request(
        url, method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        text = response.read()
    return json.loads(text) if text else None


def wait_for(what, probe, timeout=180, every=0.5):
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = probe()
            if value:
                return value
        except (OSError, KeyError, IndexError, ValueError, KafkaException):
            pass
        if time.monotonic() > deadline:
            raise SystemExit(f"timed out waiting for {what}")
        time.sleep(every)


def connector_running(api, name):
    status = rest("GET", f"{api}/connectors/{name}/status")
    if any(task["state"] == "FAILED" for task in status["tasks"]):
        raise SystemExit(f"connector {name} failed:\n{status['tasks'][0]['trace'][:2000]}")
    return status["tasks"] and status["tasks"][0]["state"] == "RUNNING"


# --- stack -------------------------------------------------------------------


def start_stack():
    plugins = BENCH / "plugins"
    if not (plugins / PLUGIN).is_dir():
        log("downloading the Iceberg sink runtime")
        plugins.mkdir(exist_ok=True)
        archive = plugins / f"{PLUGIN}.zip"
        urllib.request.urlretrieve(PLUGIN_URL, archive)
        with zipfile.ZipFile(archive) as bundle:
            bundle.extractall(plugins)
        archive.unlink()
    if not (plugins / SPARK_RUNTIME).is_file():
        log("downloading the Iceberg Spark runtime")
        urllib.request.urlretrieve(SPARK_RUNTIME_URL, plugins / SPARK_RUNTIME)
    compose("down", "--volumes", "--remove-orphans")
    for name in ("iceberg", "icepack"):
        shutil.rmtree(WORK / name, ignore_errors=True)
        (WORK / name).mkdir(parents=True)
    (WORK / "passwd").write_text(f"bench:x:{os.getuid()}:0:bench:/kafka:/sbin/nologin\n")
    log("starting Postgres, Kafka and Debezium")
    compose("up", "--detach", "--wait", "postgres", "kafka", "connect")
    with psycopg.connect(POSTGRES, autocommit=True) as pg:
        pg.execute(
            """
            CREATE TABLE payments (
                shop_id bigint NOT NULL, id bigint NOT NULL, day integer NOT NULL,
                amount bigint NOT NULL, status text NOT NULL, currency text NOT NULL,
                note text, PRIMARY KEY (shop_id, id)
            )
            """
        )
        # Deletes must carry the old row: icepack partitions by its day.
        pg.execute("ALTER TABLE payments REPLICA IDENTITY FULL")
    wait_for("the Debezium REST API", lambda: rest("GET", f"{SOURCE_API}/connectors") is not None)
    rest("PUT", f"{SOURCE_API}/connectors/source/config", {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "plugin.name": "pgoutput",
        "database.hostname": "postgres", "database.port": "5432",
        "database.user": "bench", "database.password": "bench", "database.dbname": "bench",
        "topic.prefix": "cdc", "table.include.list": "public.payments",
        "snapshot.mode": "no_data", "tombstones.on.delete": "false",
        "max.batch.size": "8192", "max.queue.size": "65536",
    })
    wait_for("the Debezium source", lambda: connector_running(SOURCE_API, "source"))
    with psycopg.connect(POSTGRES) as pg:
        wait_for("the replication slot", lambda: pg.execute(
            "SELECT active FROM pg_replication_slots").fetchone()[0])


def load_workload(changes, shops, seed):
    """Commits `changes` row changes: inserts, updates, deletes and re-inserts."""
    rng = random.Random(seed)
    live, dead, next_id, done = [], [], [0] * shops, 0

    def row(shop, key):
        note = "NULL" if rng.random() < 0.3 else f"'ref-{rng.getrandbits(40):010x}'"
        return (f"({shop},{key},{FIRST_DAY + (shop * 31 + key) % DAYS},{rng.randrange(1, 10**7)},"
                f"'{rng.choice(STATUSES)}','{rng.choice(CURRENCIES)}',{note})")

    def take(pool, count):
        picked = []
        for _ in range(min(count, len(pool))):
            index = rng.randrange(len(pool))
            pool[index], pool[-1] = pool[-1], pool[index]
            picked.append(pool.pop())
        return picked

    started = time.monotonic()
    with psycopg.connect(POSTGRES) as pg:
        while done < changes:
            size = min(1000, changes - done)
            inserts = []
            for key in take(dead, size // 50):  # a deleted key comes back
                inserts.append(key)
            while len(inserts) < size * 55 // 100:
                shop = rng.randrange(shops)
                inserts.append((shop, next_id[shop]))
                next_id[shop] += 1
            live.extend(inserts)
            updates = take(live, min(size * 37 // 100, size - len(inserts)))
            live.extend(updates)
            deletes = take(live, size - len(inserts) - len(updates))
            dead.extend(deletes)
            pg.execute(f"INSERT INTO payments ({COLUMNS}) VALUES "
                       + ",".join(row(*key) for key in inserts))
            if updates:
                pg.execute(
                    "UPDATE payments p SET amount = v.amount, status = v.status, note = v.note "
                    f"FROM (VALUES {','.join(row(*key) for key in updates)}) AS v ({COLUMNS}) "
                    "WHERE p.shop_id = v.shop_id AND p.id = v.id")
            if deletes:
                pg.execute("DELETE FROM payments WHERE (shop_id, id) IN ("
                           + ",".join(f"({s},{k})" for s, k in deletes) + ")")
            pg.commit()
            done += len(inserts) + len(updates) + len(deletes)
    return time.monotonic() - started


def topic_end():
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "bench-probe"})
    try:
        return consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)[1]
    finally:
        consumer.close()


def read_topic(count):
    """Returns (key, row or None) per offset, decoded independently of icepack."""
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "bench-truth",
                         "enable.auto.commit": False})
    consumer.assign([TopicPartition(TOPIC, 0, 0)])
    events, size = [], 0
    while len(events) < count:
        for message in consumer.consume(10000, timeout=10):
            assert message.error() is None and message.offset() == len(events)
            size += len(message.value())
            envelope = json.loads(message.value())
            image = envelope["after"] or envelope["before"]
            row = tuple(image[c] for c in COLUMNS.split(", "))
            events.append((row[:2], None if envelope["op"] == "d" else row, envelope["op"]))
    consumer.close()
    return events, size


def postgres_rows():
    with psycopg.connect(POSTGRES) as pg:
        return pg.execute(f"SELECT {COLUMNS} FROM payments ORDER BY shop_id, id").fetchall()


def digest(rows):
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16]


# --- icepack -----------------------------------------------------------------


class Icepack:
    def __init__(self, binary, warehouse, commit_ms):
        self.binary, self.warehouse, self.commit_ms = binary, warehouse, commit_ms

    def command(self, *args):
        return [str(self.binary), "--warehouse", str(self.warehouse), *map(str, args)]

    def json(self, *args):
        return json.loads(subprocess.check_output(self.command(*args)))

    def ingest(self, limit):
        return self.command(
            "kafka", "--brokers", BROKERS, "--topic", TOPIC, "--partition", 0,
            "--cluster", "bench", "--format", "debezium", "--limit", limit,
            "--max-latency-ms", self.commit_ms, "--buckets", BUCKETS)

    def exists(self):
        return (self.warehouse / "catalog.sqlite").exists()

    def offset(self):
        if not self.exists():
            return -1
        return next(iter(self.json("checkpoints").values()), -1)

    def orphans(self):
        return len(self.json("gc")["orphans"]) if self.exists() else 0

    def files(self):
        snapshot = self.json("inspect")["table"]["snapshot"]
        load = lambda path: json.loads((self.warehouse / path).read_text())
        return [str(self.warehouse / f["path"])
                for ref in load(snapshot["manifest_list"]) for f in load(ref["path"])["files"]]

    def relation(self):
        return f"read_parquet({self.files()!r})"

    def rows(self):
        if self.offset() < 0:
            return []
        return duckdb.sql(
            f"SELECT {COLUMNS} FROM {self.relation()} ORDER BY shop_id, id").fetchall()


def icepack_clean(binary, name, total, commit_ms):
    table = Icepack(binary, WORK / "icepack" / name, commit_ms)
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.monotonic()
    metrics = json.loads(subprocess.check_output(table.ingest(total)))
    wall = time.monotonic() - started
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    info = table.json("inspect", "--verify")["table"]
    return table, {
        "seconds": wall,
        "changes_per_second": total / wall,
        "cpu_seconds": (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime),
        "peak_rss_bytes": metrics["peak_process_rss_bytes"],
        "commits": metrics["commits"],
        "data_files": info["data_files"], "delete_files": info["delete_files"],
        "table_bytes": info["bytes"],
    }


def icepack_crash(binary, events, total, commit_ms, kills, clean_seconds, seed):
    """SIGKILLs the writer at random points and checks every state it leaves."""
    rng = random.Random(seed)
    table = Icepack(binary, WORK / "icepack" / "crash", commit_ms=500)
    state, applied, rounds = {}, 0, []

    def advance(offset):
        nonlocal applied
        while applied <= offset:
            key, row, _ = events[applied]
            state.pop(key, None) if row is None else state.__setitem__(key, row)
            applied += 1
        return sorted(state.values())

    for attempt in range(kills):
        committed = table.offset()
        remaining = (total - committed - 1) / total
        delay = 0.6 + rng.uniform(0.1, 0.7) * clean_seconds * remaining
        process = subprocess.Popen(table.ingest(total - committed - 1), stdout=subprocess.DEVNULL)
        time.sleep(delay)
        alive = process.poll() is None
        process.send_signal(signal.SIGKILL)
        process.wait()
        offset = table.offset()
        orphans = table.orphans()
        matches = table.rows() == advance(offset)
        rounds.append({"kill_after_seconds": round(delay, 3), "killed_while_running": alive,
                       "committed_offset": offset, "orphaned_generations": orphans,
                       "matches_replay_prefix": matches})
        log(f"  kill {attempt + 1}: offset {offset}, {orphans} orphaned, prefix match {matches}")
    remaining = total - table.offset() - 1
    final = json.loads(subprocess.check_output(table.ingest(remaining))) if remaining else None
    table.json("gc", "--apply")
    table.json("inspect", "--verify")
    return table, {
        "kills": rounds,
        "skipped_replay_after_restart": final and final["skipped_replay"],
        "final_offset": table.offset(),
    }


# --- Iceberg sink ------------------------------------------------------------


def cgroup(name):
    return int(compose("exec", "-T", "sink", "cat", f"/sys/fs/cgroup/{name}").split()[-1])


def sink_cpu_seconds():
    stat = compose("exec", "-T", "sink", "cat", "/sys/fs/cgroup/cpu.stat")
    return int(stat.split("usage_usec ")[1].split()[0]) / 1e6


def start_sink_worker():
    compose("up", "--detach", "--force-recreate", "--wait", "sink")
    wait_for("the sink REST API", lambda: rest("GET", f"{SINK_API}/connectors") is not None)


def create_sink(name, commit_ms):
    rest("PUT", f"{SINK_API}/connectors/{name}/config", {
        "connector.class": "io.tabular.iceberg.connect.IcebergSinkConnector",
        "tasks.max": "1", "topics": TOPIC,
        "transforms": "dbz",
        "transforms.dbz.type": "io.tabular.iceberg.connect.transforms.DebeziumTransform",
        "iceberg.tables": f"bench.{name}",
        "iceberg.tables.cdc-field": "_cdc.op",
        "iceberg.tables.auto-create-enabled": "true",
        "iceberg.tables.default-id-columns": "shop_id,id",
        "iceberg.tables.default-partition-by": f"bucket(shop_id, {BUCKETS}),day",
        "iceberg.control.commit.interval-ms": str(commit_ms),
        "iceberg.control.group-id": f"cg-control-{name}",
        "iceberg.catalog.type": "hadoop", "iceberg.catalog.warehouse": "file:///warehouse",
        "consumer.override.auto.offset.reset": "earliest",
        "consumer.override.max.poll.records": "5000",
    })


def iceberg_path(name):
    return WORK / "iceberg" / "bench" / name


def iceberg_snapshots(name):
    metadata = iceberg_path(name) / "metadata"
    version = int((metadata / "version-hint.text").read_text())
    return json.loads((metadata / f"v{version}.metadata.json").read_text()).get("snapshots", [])


def iceberg_relation(name):
    return f"iceberg_scan('{iceberg_path(name)}', allow_moved_paths = true)"


def iceberg_rows(name):
    return duckdb.sql(
        f"SELECT {COLUMNS} FROM {iceberg_relation(name)} ORDER BY shop_id, id").fetchall()


def iceberg_files(name):
    """Returns (kind, local path) for every live file of the current snapshot."""
    files = duckdb.sql(
        f"SELECT manifest_content, file_path FROM iceberg_metadata('{iceberg_path(name)}', "
        "allow_moved_paths = true) WHERE status <> 'DELETED'").fetchall()
    return [(kind, iceberg_path(name) / path.split(f"/{name}/", 1)[1]) for kind, path in files]


def iceberg_layout(name):
    files = iceberg_files(name)
    return {
        "data_files": sum(kind == "DATA" for kind, _ in files),
        "delete_files": sum(kind == "DELETE" for kind, _ in files),
        "table_bytes": sum(path.stat().st_size for _, path in files),
    }


def iceberg_data_relation(name):
    """The table's data files read as plain Parquet, without applying delete files."""
    paths = sorted(str(path) for kind, path in iceberg_files(name) if kind == "DATA")
    return f"read_parquet({paths!r})"


def iceberg_compact(name):
    """Rewrites every data file of the table with its deletes applied, using Spark."""
    before = len(iceberg_snapshots(name))
    compose("up", "--detach", "--force-recreate", "--wait", "compact")
    result = json.loads(compose("exec", "-T", "compact", "python3", "/opt/compact.py",
                                f"bench.{name}").strip().splitlines()[-1])
    compose("rm", "--stop", "--force", "compact")
    return {
        **result,
        "snapshot_summaries": [s["summary"] for s in iceberg_snapshots(name)[before:]],
        **iceberg_layout(name),
    }


def iceberg_clean(name, written, commit_ms, total):
    start_sink_worker()
    idle = cgroup("memory.current")
    cpu = sink_cpu_seconds()
    started = time.time()
    create_sink(name, commit_ms)

    def caught_up():
        snapshots = iceberg_snapshots(name)
        added = sum(int(s["summary"].get("added-records", 0)) for s in snapshots)
        return added >= written and snapshots

    snapshots = wait_for(f"Iceberg table {name}", caught_up, timeout=1800)
    seconds = snapshots[-1]["timestamp-ms"] / 1000 - started
    return {
        "seconds": seconds,
        "changes_per_second": total / seconds,
        "cpu_seconds": sink_cpu_seconds() - cpu,
        "peak_rss_bytes": cgroup("memory.peak"),
        "idle_worker_bytes": idle,
        "commits": len(snapshots),
        **iceberg_layout(name),
    }


def iceberg_crash(name, expected, written, commit_ms, kills, clean_seconds, seed):
    rng = random.Random(seed)
    start_sink_worker()
    create_sink(name, commit_ms)
    rounds = []
    for _ in range(kills):
        # The task needs about ten seconds to join its groups before it writes.
        delay = commit_ms / 1000 + 10 + rng.uniform(0, clean_seconds * 0.5)
        time.sleep(delay)
        compose("kill", "--signal", "KILL", "sink")
        try:
            snapshots = len(iceberg_snapshots(name))
        except (OSError, ValueError):
            snapshots = 0
        rounds.append({"kill_after_seconds": round(delay, 3), "snapshots_at_kill": snapshots})
        log(f"  kill after {delay:.1f}s with {snapshots} snapshots committed")
        compose("start", "sink")
        wait_for("the sink REST API", lambda: rest("GET", f"{SINK_API}/connectors") is not None)
    deadline, rows = time.monotonic() + 600, None
    while time.monotonic() < deadline:
        try:
            added = sum(int(s["summary"].get("added-records", 0)) for s in iceberg_snapshots(name))
        except (OSError, ValueError):
            added = 0
        if added >= written:
            time.sleep(commit_ms / 1000 * 2)  # let any trailing commit land
            rows = iceberg_rows(name)
            break
        time.sleep(1)
    rows = iceberg_rows(name) if rows is None else rows
    extra = len(set(rows) - set(expected))
    missing = len(set(expected) - set(rows))
    return {
        "kills": rounds, "rows": len(rows), "matches_postgres": rows == expected,
        "rows_not_in_postgres": extra, "postgres_rows_missing": missing,
        "duplicate_keys": len(rows) - len({r[:2] for r in rows}),
    }


# --- scans -------------------------------------------------------------------


def queries(shop):
    return {
        "full_aggregate": "SELECT count(*), sum(amount) FROM {t}",
        "one_shop": f"SELECT count(*), sum(amount) FROM {{t}} WHERE shop_id = {shop}",
        "one_day_by_status": f"SELECT status, count(*), sum(amount) FROM {{t}} "
                             f"WHERE day = {FIRST_DAY + 3} GROUP BY status ORDER BY status",
    }


def scans(relations, shop, runs=3, same_answer=True):
    """Median DuckDB time per query and relation, in milliseconds."""
    result = {}
    for query, sql in queries(shop).items():
        answers = {}
        for engine, relation in relations.items():
            timings = []
            for _ in range(runs):
                with duckdb.connect() as con:
                    con.execute("LOAD iceberg")
                    started = time.perf_counter()
                    answers[engine] = con.execute(sql.format(t=relation)).fetchall()
                    timings.append(time.perf_counter() - started)
            result.setdefault(query, {})[engine] = statistics.median(timings) * 1000
        if same_answer:
            assert len({repr(a) for a in answers.values()}) == 1, (query, answers)
    return result


# --- main --------------------------------------------------------------------


def median_run(runs):
    middle = sorted(runs, key=lambda r: r["seconds"])[len(runs) // 2]
    return {**middle, "all_seconds": [round(r["seconds"], 3) for r in runs]}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--changes", type=int, default=1_000_000)
    parser.add_argument("--shops", type=int, default=64)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--kills", type=int, default=8)
    parser.add_argument("--sink-kills", type=int, default=3)
    parser.add_argument("--commit-ms", type=int, default=5000,
                        help="freshness target given to both consumers")
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--binary", type=Path, default=REPO / "target/release/icepack")
    parser.add_argument("--out", type=Path, default=BENCH / "results" / "results.json")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()
    duckdb.sql("INSTALL iceberg; LOAD iceberg")

    start_stack()
    log(f"committing {args.changes:,} changes to Postgres")
    load_seconds = load_workload(args.changes, args.shops, args.seed)
    wait_for("Debezium to publish every change", lambda: topic_end() >= args.changes, timeout=1800)
    capture_seconds = time.monotonic()
    events, topic_bytes = read_topic(args.changes)
    assert topic_end() == args.changes
    expected = postgres_rows()
    state = {}
    for key, row, _ in events:
        state.pop(key, None) if row is None else state.__setitem__(key, row)
    assert sorted(state.values()) == expected, "topic replay disagrees with Postgres"
    ops = {op: sum(1 for e in events if e[2] == op) for op in "cud"}
    written = ops["c"] + ops["u"]
    log(f"topic holds {ops} in {topic_bytes / 1e6:.0f} MB; {len(expected):,} live rows")

    log("icepack: clean catch-up")
    runs = []
    for index in range(args.runs):
        table, run = icepack_clean(args.binary, f"clean{index}", args.changes, args.commit_ms)
        runs.append(run)
        log(f"  {run['seconds']:.2f}s, {run['peak_rss_bytes'] / 1e6:.0f} MB peak")
    icepack = median_run(runs)
    icepack_rows = table.rows()

    log("Iceberg sink: clean catch-up")
    runs = []
    for index in range(args.runs):
        name = f"payments_r{index}"
        run = iceberg_clean(name, written, args.commit_ms, args.changes)
        runs.append(run)
        log(f"  {run['seconds']:.2f}s, {run['peak_rss_bytes'] / 1e6:.0f} MB peak")
    iceberg = median_run(runs)
    sink_rows = iceberg_rows(name)

    log("scanning both tables with DuckDB")
    shop = args.shops // 2
    scan = scans({"icepack": table.relation(), "iceberg": iceberg_relation(name)}, shop)
    # Timing only: without the delete files these answers include stale rows.
    raw = scans({"iceberg": iceberg_data_relation(name)}, shop, same_answer=False)

    log("compacting the Iceberg table with Spark")
    compaction = iceberg_compact(name)
    log(f"  {compaction['seconds']:.1f}s, {compaction['data_files']} data files, "
        f"{compaction['delete_files']} delete files")
    compacted_rows = iceberg_rows(name)
    scan_compacted = scans({"icepack": table.relation(), "iceberg": iceberg_relation(name)}, shop)
    raw_compacted = scans({"iceberg": iceberg_data_relation(name)}, shop)
    breakdown = {query: {
        "iceberg_scan": scan[query]["iceberg"],
        "data_files_without_deletes": raw[query]["iceberg"],
        "compacted_iceberg_scan": scan_compacted[query]["iceberg"],
        "compacted_data_files": raw_compacted[query]["iceberg"],
        "icepack": scan_compacted[query]["icepack"],
    } for query in scan}

    log("icepack: kill -9 during ingest")
    crashed, crash = icepack_crash(args.binary, events, args.changes, args.commit_ms,
                                   args.kills, icepack["seconds"], args.seed)
    crash_rows = crashed.rows()
    crash.update(matches_clean_replay=crash_rows == icepack_rows,
                 matches_postgres=crash_rows == expected, rows=len(crash_rows))

    log("Iceberg sink: kill -9 during ingest")
    sink_crash = iceberg_crash("payments_crash", expected, written, args.commit_ms,
                               args.sink_kills, iceberg["seconds"], args.seed)

    cpu = next((l.split(":")[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "")
    results = {
        "environment": {
            "cpu": cpu, "cores": os.cpu_count(),
            "memory_gb": round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30),
            "kernel": platform.release(),
            "icepack": subprocess.check_output(
                ["git", "describe", "--always", "--dirty"], cwd=REPO, text=True).strip(),
            "postgres": "16", "kafka": "3.9.2", "debezium": "3.7.1.Final",
            "iceberg_sink": "iceberg-kafka-connect 0.6.19 (Iceberg 1.5.2) on Kafka Connect 3.7, Java 21",
            "iceberg_compaction": "Spark 3.5.8 rewrite_data_files, Iceberg 1.10.1, Java 17",
            "duckdb": duckdb.__version__,
        },
        "workload": {
            "changes": args.changes, "inserts": ops["c"], "updates": ops["u"],
            "deletes": ops["d"], "live_rows": len(expected), "shops": args.shops,
            "days": DAYS, "topic_bytes": topic_bytes, "seed": args.seed,
            "commit_interval_ms": args.commit_ms, "buckets": BUCKETS,
            "postgres_load_seconds": round(load_seconds, 2),
        },
        "ingest": {"icepack": icepack, "iceberg": iceberg},
        "scan_ms": scan,
        "compaction": {key: value for key, value in compaction.items()},
        "scan_ms_compacted": scan_compacted,
        "scan_ms_breakdown": breakdown,
        "correctness": {
            "postgres_digest": digest(expected),
            "icepack_digest": digest(icepack_rows), "iceberg_digest": digest(sink_rows),
            "icepack_matches_postgres": icepack_rows == expected,
            "iceberg_matches_postgres": sink_rows == expected,
            "compacted_iceberg_matches_postgres": compacted_rows == expected,
        },
        "crash": {"icepack": crash, "iceberg": sink_crash},
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(results, indent=2) + "\n")
    log(f"wrote {args.out}")
    if not args.keep:
        compose("down", "--volumes")
    ok = (results["correctness"]["icepack_matches_postgres"] and crash["matches_clean_replay"]
          and results["correctness"]["compacted_iceberg_matches_postgres"]
          and all(k["matches_replay_prefix"] for k in crash["kills"]))
    raise SystemExit(0 if ok else "icepack correctness check failed")


if __name__ == "__main__":
    main()
