"""Run one Spark job with spark-submit on the master droplet and print its wall-clock time.

Usage (on the master droplet):
    python3 /opt/sparkapp/scripts/bench_runner.py /opt/sparkapp/spark_jobs/task_kmeans.py \
        --input s3a://... --format parquet --output s3a://... --params '{...}'
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ENV_FILE = Path("/opt/sparkapp/.env")


def load_env():
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def main():
    load_env()
    master = os.environ.get("SPARK_MASTER_URL", "spark://127.0.0.1:7077")
    spark_home = os.environ.get("SPARK_HOME", "/opt/spark")
    cmd = [f"{spark_home}/bin/spark-submit", "--master", master, sys.argv[1]] + sys.argv[2:]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True)
    t1 = time.time()
    tail = (p.stdout or "") + "\n" + (p.stderr or "")
    print("BENCH_RESULT:" + json.dumps({"seconds": round(t1 - t0, 2), "rc": p.returncode, "tail": tail[-1500:]}))


if __name__ == "__main__":
    main()
