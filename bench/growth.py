#!/usr/bin/env python3
"""Write amplification and compaction cost as the table outgrows memory.

The icepack process, the Iceberg sink worker and the Spark compaction each run
under the same cgroup memory limit, which counts page cache and allows no swap.
The table grows in stages from below that limit to several times it. At each
stage both consumers catch up on the same window of row changes from one
Debezium topic, then Spark compacts the sink table and expires its old
snapshots. Every measured step starts with a dropped page cache, and its disk
reads and writes come from the cgroup's io.stat after a sync.

Needs Docker and passwordless sudo (cgroups and drop_caches). Results go to
results/growth.json; the README describes the method and its limits.
"""

import argparse
import array
import json
import os
import platform
import random
import socket
import sqlite3
import subprocess
import threading
import time
from pathlib import Path

import duckdb
import psycopg
from confluent_kafka import Consumer, TopicPartition

import run
from run import (BENCH, BROKERS, BUCKETS, COLUMNS, CURRENCIES, DAYS, FIRST_DAY, POSTGRES,
                 SINK_API, STATUSES, TOPIC, WORK, compose, create_sink, iceberg_layout,
                 iceberg_path, iceberg_relation, iceberg_snapshots, log, rest, topic_end,
                 wait_for)

CGROUP = Path("/sys/fs/cgroup")
TABLE = "growth"


# --- workload ----------------------------------------------------------------


class Workload:
    """Keeps the live and deleted keys so later stages can update and delete them."""

    def __init__(self, shops, seed, note_bytes):
        self.rng = random.Random(seed)
        self.shops, self.note_bytes = shops, note_bytes
        self.live, self.dead = array.array("q"), array.array("q")
        self.next_id = [0] * shops
        self.changes = 0

    @classmethod
    def from_postgres(cls, shops, seed, note_bytes):
        """Rebuilds the key state of an interrupted run from the table itself."""
        workload = cls(shops, seed, note_bytes)
        with psycopg.connect(POSTGRES) as pg:
            live = {(shop << 32) + id_ for shop, id_ in
                    pg.execute("SELECT shop_id, id FROM payments")}
        for key in live:
            shop, id_ = divmod(key, 1 << 32)
            workload.next_id[shop] = max(workload.next_id[shop], id_ + 1)
        workload.live.extend(sorted(live))
        workload.dead.extend(k for shop in range(shops) for k in
                             range(shop << 32, (shop << 32) + workload.next_id[shop])
                             if k not in live)
        workload.changes = topic_end()
        return workload

    def row(self, key):
        shop, id_ = divmod(key, 1 << 32)
        note = None if self.rng.random() < 0.3 else self.rng.randbytes(self.note_bytes // 2).hex()
        return (shop, id_, FIRST_DAY + (shop * 31 + id_) % DAYS, self.rng.randrange(1, 10**7),
                self.rng.choice(STATUSES), self.rng.choice(CURRENCIES), note)

    def new_key(self):
        shop = self.rng.randrange(self.shops)
        self.next_id[shop] += 1
        return (shop << 32) + self.next_id[shop] - 1

    @staticmethod
    def take(pool, rng, count):
        picked = []
        for _ in range(min(count, len(pool))):
            index = rng.randrange(len(pool))
            pool[index], pool[-1] = pool[-1], pool[index]
            picked.append(pool.pop())
        return picked

    def grow(self, rows):
        """Inserts `rows` new keys with COPY."""
        with psycopg.connect(POSTGRES) as pg:
            done = 0
            while done < rows:
                size = min(50_000, rows - done)
                with pg.cursor().copy(f"COPY payments ({COLUMNS}) FROM STDIN") as copy:
                    for _ in range(size):
                        key = self.new_key()
                        self.live.append(key)
                        copy.write_row(self.row(key))
                pg.commit()
                done += size
        self.changes += rows

    def mix(self, changes):
        """Commits `changes` changes in batches of 1,000: 55% inserts (some re-inserting
        deleted keys), 37% updates of distinct live keys and 8% deletes, as run.py does."""
        literal = lambda r: "(" + ",".join(
            "NULL" if v is None else f"'{v}'" if isinstance(v, str) else str(v) for v in r) + ")"
        counts = {"inserts": 0, "updates": 0, "deletes": 0}
        with psycopg.connect(POSTGRES) as pg:
            done = 0
            while done < changes:
                size = min(1000, changes - done)
                inserts = self.take(self.dead, self.rng, size // 50)
                while len(inserts) < size * 55 // 100:
                    inserts.append(self.new_key())
                updates = [self.live[i] for i in
                           self.rng.sample(range(len(self.live)), size * 37 // 100)]
                deletes = self.take(self.live, self.rng, size - len(inserts) - len(updates))
                # A key updated in this batch may also be deleted; Postgres applies the
                # update first, so both events reach the topic.
                self.live.extend(inserts)
                self.dead.extend(deletes)
                pg.execute(f"INSERT INTO payments ({COLUMNS}) VALUES "
                           + ",".join(literal(self.row(k)) for k in inserts))
                pg.execute(
                    "UPDATE payments p SET amount = v.amount, status = v.status, note = v.note "
                    f"FROM (VALUES {','.join(literal(self.row(k)) for k in updates)}) "
                    f"AS v ({COLUMNS}) WHERE p.shop_id = v.shop_id AND p.id = v.id")
                if deletes:
                    pg.execute("DELETE FROM payments WHERE (shop_id, id) IN ("
                               + ",".join(f"({k >> 32},{k & 0xFFFFFFFF})" for k in deletes) + ")")
                pg.commit()
                for name, keys in (("inserts", inserts), ("updates", updates),
                                   ("deletes", deletes)):
                    counts[name] += len(keys)
                done += size
        self.changes += changes
        return counts


def topic_bytes(start, end):
    """Sums the Kafka value bytes of offsets [start, end)."""
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "growth-bytes",
                         "enable.auto.commit": False})
    consumer.assign([TopicPartition(TOPIC, 0, start)])
    seen, size = start, 0
    while seen < end:
        for message in consumer.consume(10000, timeout=10):
            if message.offset() < end:
                size += len(message.value())
            seen = message.offset() + 1
    consumer.close()
    return size


# --- measurement -------------------------------------------------------------


def sudo(*command):
    subprocess.run(["sudo", "-n", *map(str, command)], check=True)


def drop_caches():
    sudo("sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches")


def cgroup_stats(path):
    """Reads CPU, peak memory, OOM kills and disk bytes of one cgroup after a sync."""
    os.sync()
    read, written = 0, 0
    for line in (path / "io.stat").read_text().splitlines():
        fields = dict(f.split("=") for f in line.split()[1:])
        read += int(fields.get("rbytes", 0))
        written += int(fields.get("wbytes", 0))
    cpu = dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())
    events = dict(line.split() for line in (path / "memory.events").read_text().splitlines())
    return {
        "cpu_seconds": int(cpu["usage_usec"]) / 1e6,
        "peak_memory_bytes": int((path / "memory.peak").read_text()),
        "oom_kills": int(events["oom_kill"]),
        "disk_read_bytes": read,
        "disk_written_bytes": written,
    }


def container_cgroup(service):
    container = compose("ps", "--quiet", service).strip()
    return CGROUP / "system.slice" / f"docker-{container}.scope"


def new_file_bytes(root, since):
    """Bytes of the files under root modified at or after `since` (still on disk)."""
    return sum(p.stat().st_size for p in root.rglob("*")
               if p.is_file() and p.stat().st_mtime >= since)


# --- icepack -----------------------------------------------------------------


class Icepack(run.Icepack):
    def capped(self, limit, memory, commit_every, latency_ms):
        """Reads `limit` more changes in a fresh cgroup capped at `memory` bytes."""
        group = CGROUP / "icepack-growth"
        if group.exists():
            sudo("rmdir", group)
        sudo("mkdir", group)
        sudo("sh", "-c", f"echo {memory} > {group}/memory.max && "
                         f"echo 0 > {group}/memory.swap.max")
        command = [*self.command(
            "kafka", "--brokers", BROKERS, "--topic", TOPIC, "--partition", 0,
            "--cluster", "bench", "--format", "debezium", "--limit", limit,
            "--max-latency-ms", latency_ms, "--buckets", BUCKETS,
            "--commit-every", commit_every)]
        drop_caches()
        started = time.time()
        process = subprocess.run(
            ["sudo", "-n", "sh", "-c",
             f'echo $$ > {group}/cgroup.procs && exec setpriv --reuid={os.getuid()} '
             f'--regid={os.getgid()} --init-groups "$@"', "icepack", *command],
            stdout=subprocess.PIPE, text=True)
        seconds = time.time() - started
        stats = cgroup_stats(group)
        sudo("rmdir", group)
        result = {"exit_code": process.returncode, "seconds": seconds, **stats}
        if process.returncode:
            raise SystemExit(f"icepack failed under the cap: {result}")
        metrics = json.loads(process.stdout)
        result.update(commits=metrics["commits"],
                      new_object_bytes=new_file_bytes(self.warehouse / "objects", started))
        return result

    def layout(self):
        info = self.json("inspect", "--verify")["table"]
        catalog = sum(p.stat().st_size for p in self.warehouse.glob("catalog.sqlite*"))
        return {"data_files": info["data_files"], "table_bytes": info["bytes"],
                "catalog_bytes": catalog}

    def expire(self):
        """Deletes the Parquet files that only older versions reference."""
        live = set(self.files())
        removed = 0
        for path in (self.warehouse / "objects").rglob("*.parquet"):
            if str(path) not in live:
                removed += path.stat().st_size
                path.unlink()
        return removed


# --- Iceberg sink ------------------------------------------------------------


def sink_catch_up(name, written, first, commit_ms):
    """Starts a fresh capped worker and waits until it has committed `written` rows."""
    drop_caches()
    started = time.time()
    compose("up", "--detach", "--force-recreate", "--wait", "sink")
    wait_for("the sink REST API", lambda: rest("GET", f"{SINK_API}/connectors") is not None)
    ready = time.time()
    if first:
        create_sink(name, commit_ms)
    container = compose("ps", "--quiet", "sink").strip()
    group = CGROUP / "system.slice" / f"docker-{container}.scope"

    def caught_up():
        state = subprocess.check_output(
            ["docker", "inspect", "-f", "{{.State.Status}} {{.State.OOMKilled}}", container],
            text=True).split()
        if state[0] != "running":
            raise SystemExit(f"the sink worker stopped under the cap (OOM killed: {state[1]})")
        if not iceberg_path(name).exists():
            return None
        snapshots = [s for s in iceberg_snapshots(name)
                     if s["timestamp-ms"] >= started * 1000 and s.get("operation") != "replace"]
        added = sum(int(s["summary"].get("added-records", 0)) for s in snapshots)
        return snapshots if added >= written else None

    snapshots = wait_for(f"Iceberg table {name}", caught_up, timeout=7200, every=1)
    stats = cgroup_stats(group)
    compose("stop", "sink")
    return {
        "seconds": snapshots[-1]["timestamp-ms"] / 1000 - ready,
        "worker_start_seconds": ready - started,
        "commits": len(snapshots),
        "new_file_bytes": new_file_bytes(iceberg_path(name), started),
        **stats,
    }


def compact(name, memory_mb):
    """Compacts the sink table with Spark under `memory_mb`, then expires old snapshots.
    A run the kernel kills for memory is returned with `"oom": true`."""
    drop_caches()
    saved = {k: os.environ[k] for k in ("GROWTH_MEMORY", "GROWTH_SPARK_HEAP")}
    os.environ.update(GROWTH_MEMORY=f"{memory_mb}m", GROWTH_SPARK_HEAP=f"{memory_mb * 5 // 8}m")
    try:
        compose("up", "--detach", "--force-recreate", "--wait", "compact")
    finally:
        os.environ.update(saved)
    group = container_cgroup("compact")
    started = time.monotonic()
    process = subprocess.run(
        ["docker", "compose", "exec", "-T", "compact", "python3", "/opt/compact.py",
         f"bench.{name}", "--expire"],
        cwd=BENCH, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    stats = {"memory_bytes": memory_mb << 20, **cgroup_stats(group)}
    compose("rm", "--stop", "--force", "compact")
    if process.returncode:
        if not stats["oom_kills"]:
            raise SystemExit(f"compaction failed: {stats}\n{process.stdout[-3000:]}")
        log(f"compaction killed for memory after {time.monotonic() - started:.0f} s")
        return {"oom": True, "seconds_until_killed": time.monotonic() - started, **stats}
    result = json.loads(process.stdout.strip().splitlines()[-1])
    return {"oom": False, **result, **stats, **iceberg_layout(name)}


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def sail_expire(name):
    """Deletes the data and delete files the current snapshot no longer references.
    The pysail release has no expire_snapshots procedure; icepack's expire does the
    same file cleanup."""
    live = {path for _, path in run.iceberg_files(name)}
    removed = 0
    for path in (iceberg_path(name) / "data").rglob("*"):
        if path.is_file() and path not in live:
            removed += path.stat().st_size
            path.unlink()
    return removed


def compact_sail(name, memory_mb):
    """Compacts the sink table with a Sail server under `memory_mb`, then deletes the
    files only older snapshots reference. A run the kernel kills for memory is returned
    with `"oom": true`."""
    from pyspark.sql import SparkSession

    # The sink records data files under the container path /warehouse.
    sudo("ln", "-sfn", WORK / "iceberg", "/warehouse")
    group = CGROUP / "sail-compact"
    if group.exists():
        sudo("rmdir", group)
    sudo("mkdir", group)
    memory = memory_mb << 20
    sudo("sh", "-c", f"echo {memory} > {group}/memory.max && echo 0 > {group}/memory.swap.max")
    # A fresh port per attempt, so a client abandoned by a killed attempt cannot reach
    # the next server.
    port = free_port()
    spill = WORK / "sail.tmp"
    spill.mkdir(exist_ok=True)
    drop_caches()
    started = time.monotonic()
    server = subprocess.Popen(
        ["sudo", "-n", "sh", "-c",
         f'echo $$ > {group}/cgroup.procs && exec setpriv --reuid={os.getuid()} '
         f'--regid={os.getgid()} --init-groups "$@"', "sail", "env",
         # Like the JVM heaps, Sail's query memory gets 640 MiB per GiB of the cap,
         # and spills past it.
         "SAIL_RUNTIME__MEMORY_POOL__TYPE=fair",
         f"SAIL_RUNTIME__MEMORY_POOL__FAIR__MAX_SIZE={memory * 5 // 8}",
         f"SAIL_RUNTIME__TEMPORARY_FILES__PATHS=[\"{spill}\"]",
         str(BENCH / "work" / "venv" / "bin" / "sail"), "spark", "server",
         "--port", str(port)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    outcome = {}

    def work():
        try:
            spark = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").create()
            spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '/warehouse/bench/{name}'")
            # pysail's rewrite_data_files refuses tables with delete files, so the table
            # is rewritten whole with the deletes applied, which is what rewrite-all does.
            procedure = time.monotonic()
            spark.sql(f"INSERT OVERWRITE {name} SELECT * FROM {name}").collect()
            outcome["result"] = {"procedure_seconds": time.monotonic() - procedure}
            spark.stop()
        except Exception as e:  # the procedure failed
            outcome["error"] = e

    try:
        wait_for("the Sail server", lambda: socket.create_connection(
            ("127.0.0.1", port), timeout=1).close() or True)
        # The Spark Connect client keeps retrying a server the kernel killed, so the
        # work runs in a thread that is abandoned once the server exits.
        worker = threading.Thread(target=work, daemon=True)
        worker.start()
        while worker.is_alive() and server.poll() is None:
            worker.join(1)
    finally:
        # The server runs as this user; "[s]" keeps pkill from matching itself.
        subprocess.run(["pkill", "-f", f"bin/[s]ail spark server --port {port}"])
        server.wait()
    result, error = outcome.get("result"), outcome.get("error", "the Sail server exited")
    seconds = time.monotonic() - started
    stats = {"memory_bytes": memory, **cgroup_stats(group)}
    sudo("rmdir", group)
    if result is None:
        if not stats["oom_kills"]:
            raise SystemExit(f"Sail compaction failed: {stats}\n{error}")
        log(f"Sail compaction killed for memory after {seconds:.0f} s")
        return {"oom": True, "seconds_until_killed": seconds, **stats}
    expire = time.monotonic()
    result.update(expired_bytes=sail_expire(name), expire_seconds=time.monotonic() - expire)
    return {"oom": False, **result, "seconds": seconds, **stats, **iceberg_layout(name)}


def compact_with_retry(name, memory_mb, engine="spark"):
    """Spark gets one retry under twice the cap. Sail's INSERT OVERWRITE holds the
    table in memory, so it keeps doubling the cap, up to eight times, until it fits."""
    run_once = compact_sail if engine == "sail" else compact
    limit = memory_mb * (8 if engine == "sail" else 2)
    attempts = [run_once(name, memory_mb)]
    while attempts[-1]["oom"] and memory_mb < limit:
        memory_mb *= 2
        log(f"retrying the compaction under {memory_mb} MiB")
        attempts.append(run_once(name, memory_mb))
    return attempts


# --- checks ------------------------------------------------------------------

AGGREGATE = ("count(*), count(DISTINCT (shop_id, id)), sum(amount), sum(shop_id * 4294967296 + id),"
             " count(note), sum(length(note)), sum(day)")


def postgres_aggregate():
    with psycopg.connect(POSTGRES) as pg:
        return [int(v or 0) for v in pg.execute(f"SELECT {AGGREGATE} FROM payments").fetchone()]


def duck_aggregate(relation):
    return [int(v or 0) for v in duckdb.sql(f"SELECT {AGGREGATE} FROM {relation}").fetchone()]


# --- driver ------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stages", default="2000000,4000000,8000000",
                        help="live rows before each measured window")
    parser.add_argument("--window", type=int, default=200_000, help="changes per window")
    parser.add_argument("--memory-mb", type=int, default=1024)
    # icepack's schema caps a note at 256 bytes.
    parser.add_argument("--note-bytes", type=int, default=256)
    parser.add_argument("--shops", type=int, default=64)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--commit-ms", type=int, default=5000)
    parser.add_argument("--commit-every", type=int, default=50_000)
    parser.add_argument("--compactor", choices=("spark", "sail"), default="spark",
                        help="engine that compacts the Iceberg sink table")
    parser.add_argument("--out", type=Path, default=BENCH / "results" / "growth.json")
    parser.add_argument("--resume", action="store_true",
                        help="continue an interrupted run on the running stack, keeping the "
                             "stages already in --out")
    args = parser.parse_args()
    memory = args.memory_mb << 20
    heap = args.memory_mb * 5 // 8
    os.environ.update(COMPOSE_FILE="compose.yaml:growth.compose.yaml",
                      GROWTH_MEMORY=f"{args.memory_mb}m",
                      GROWTH_SINK_HEAP=f"-Xms256m -Xmx{heap}m",
                      GROWTH_SPARK_HEAP=f"{heap}m")
    binary = run.REPO / "target" / "release" / "icepack"
    subprocess.run(["cargo", "build", "--locked", "--release", "--features", "kafka"],
                   cwd=run.REPO, check=True)
    sudo("true")

    table = Icepack(binary, WORK / "icepack" / TABLE, args.commit_ms)
    if args.resume:
        workload = Workload.from_postgres(args.shops, args.seed, args.note_bytes)
    else:
        run.start_stack()
        workload = Workload(args.shops, args.seed, args.note_bytes)
    results = {
        "settings": {**{k: v for k, v in vars(args).items() if k != "out"},
                     "memory_bytes": memory, "sink_heap_mb": heap, "spark_driver_mb": heap,
                     "buckets": BUCKETS, "days": DAYS},
        "environment": {"cpus": os.cpu_count(), "kernel": platform.release(),
                        "memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")},
        "stages": [],
    }
    if args.resume:
        results["stages"] = json.loads(args.out.read_text())["stages"]
    done = {stage["target_live_rows"] for stage in results["stages"]}
    sink_written = len(workload.live) if args.resume else 0

    def caught_up_topic():
        return wait_for("Debezium", lambda: topic_end() >= workload.changes, timeout=3600)

    for target in map(int, args.stages.split(",")):
        if target in done:
            continue
        stage = {"target_live_rows": target}
        grow = max(0, target - len(workload.live))
        log(f"stage {target:,}: inserting {grow:,} rows")
        if grow:
            workload.grow(grow)
            caught_up_topic()
            log("growing icepack")
            # One commit per growth step: the measured window is what matters.
            stage["icepack_growth"] = table.capped(grow, memory, 1 << 40, 86_400_000)
            stage["icepack_growth_expired_bytes"] = table.expire()
            log("growing the Iceberg sink")
            stage["sink_growth"] = sink_catch_up(TABLE, grow, sink_written == 0, args.commit_ms)
            sink_written += grow
        log("compacting the grown Iceberg table")
        stage["growth_compaction"] = compact_with_retry(TABLE, args.memory_mb, args.compactor)

        stage["icepack_before"] = table.layout()
        stage["iceberg_before"] = iceberg_layout(TABLE)
        offset = topic_end()
        log(f"window of {args.window:,} changes")
        counts = workload.mix(args.window)
        caught_up_topic()
        stage["window"] = {**counts, "kafka_value_bytes": topic_bytes(offset, topic_end())}
        log("icepack window")
        stage["icepack"] = table.capped(args.window, memory, args.commit_every, args.commit_ms)
        stage["icepack_after"] = table.layout()
        stage["icepack_expired_bytes"] = table.expire()
        log("Iceberg sink window")
        written = counts["inserts"] + counts["updates"]
        stage["sink"] = sink_catch_up(TABLE, written, False, args.commit_ms)
        sink_written += written
        stage["iceberg_after_sink"] = iceberg_layout(TABLE)
        log("compacting the Iceberg table")
        stage["compaction"] = compact_with_retry(TABLE, args.memory_mb, args.compactor)

        log("checking both tables against Postgres")
        expected = postgres_aggregate()
        stage["live_rows"] = expected[0]
        stage["icepack_matches"] = duck_aggregate(table.relation()) == expected
        stage["iceberg_matches"] = duck_aggregate(iceberg_relation(TABLE)) == expected
        results["stages"].append(stage)
        args.out.write_text(json.dumps(results, indent=2) + "\n")
        log(json.dumps({k: stage[k] for k in ("live_rows", "icepack_matches", "iceberg_matches")}))
    compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
