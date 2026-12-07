"""Compacts one Iceberg table of the benchmark warehouse inside the compact container.

Run as `python3 compact.py <namespace.table>`. It starts Spark in local mode as
a child process, so the CPU time and peak resident memory it prints cover the
whole Spark JVM, including its start-up. With `--every SECONDS --stop FILE` it
keeps one Spark session and compacts again SECONDS after each compaction ends,
until FILE exists, printing every attempt. With `--expire` a single compaction
is followed by expiring every snapshot but the newest, which deletes the files
only older snapshots reference; that step is timed separately.
"""

import argparse
import json
import resource
import subprocess
import time

DRIVER = """
import json, os, sys, time
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("compact")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.local.type", "hadoop")
         .config("spark.sql.catalog.local.warehouse", "file:///warehouse")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
table, every, stop, expire = sys.argv[1], float(sys.argv[2]), sys.argv[3], sys.argv[4] == "1"


def compact():
    started = time.monotonic()
    # Rewriting every data file applies all deletes. Equality deletes then no longer
    # match any file and are dropped; position deletes still name the old files and
    # are dropped by the second procedure.
    data = spark.sql(f\"\"\"CALL local.system.rewrite_data_files(
        table => '{table}',
        options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'))\"\"\").collect()[0]
    deletes = spark.sql(f\"\"\"CALL local.system.rewrite_position_delete_files(
        table => '{table}', options => map('rewrite-all', 'true'))\"\"\").collect()[0]
    return {"procedure_seconds": time.monotonic() - started,
            "rewrite_data_files": data.asDict(),
            "rewrite_position_delete_files": deletes.asDict()}


def expire_snapshots():
    started = time.monotonic()
    now = spark.sql("SELECT date_format(current_timestamp() + INTERVAL 1 SECOND, "
                    "'yyyy-MM-dd HH:mm:ss.SSS')").first()[0]
    expired = spark.sql(f\"\"\"CALL local.system.expire_snapshots(
        table => '{table}', older_than => TIMESTAMP '{now}', retain_last => 1)\"\"\").collect()[0]
    return {"expire_seconds": time.monotonic() - started,
            "expire_snapshots": expired.asDict()}


if every < 0:
    result = compact()
    if expire:
        result.update(expire_snapshots())
    print("RESULT " + json.dumps(result), flush=True)
else:
    attempts = []
    while not os.path.exists(stop):
        started = time.time()
        try:
            attempt = {"ok": True, **compact()}
        except Exception as error:
            lines = str(error).splitlines()
            cause = next((l for l in lines if "Exception" in l), lines[0] if lines else "")
            attempt = {"ok": False, "error": cause.strip()[:300]}
        attempt.update(started=started, seconds=time.time() - started)
        attempts.append(attempt)
        deadline = time.monotonic() + every
        while time.monotonic() < deadline and not os.path.exists(stop):
            time.sleep(0.2)
    print("RESULT " + json.dumps({"attempts": attempts}), flush=True)
spark.stop()
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("table")
    parser.add_argument("--every", type=float, default=-1)
    parser.add_argument("--stop", default="/nonexistent")
    parser.add_argument("--expire", action="store_true")
    args = parser.parse_args()
    with open("/tmp/compact_driver.py", "w") as handle:
        handle.write(DRIVER)
    started = time.monotonic()
    output = subprocess.run(
        ["/opt/spark/bin/spark-submit", "--master", "local[*]",
         "--jars", "/opt/iceberg-spark-runtime.jar", "/tmp/compact_driver.py",
         args.table, str(args.every), args.stop, "1" if args.expire else "0"],
        check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True).stdout
    wall = time.monotonic() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = json.loads(next(l for l in output.splitlines() if l.startswith("RESULT "))[7:])
    print(json.dumps({
        **result,
        "seconds": wall,
        "cpu_seconds": usage.ru_utime + usage.ru_stime,
        "peak_rss_bytes": usage.ru_maxrss * 1024,
    }))


if __name__ == "__main__":
    main()
