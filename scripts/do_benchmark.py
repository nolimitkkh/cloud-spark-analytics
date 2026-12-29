"""Performance evaluation orchestrator (runs on the master droplet).

Reads /opt/sparkapp/bench_config.json which contains:
  workers: [{"name": "spark-worker-1", "private": "10.114.0.3"}, ...]   (8 droplets)
  master_private: "10.114.0.2"
  bucket, prepared_path, reps, sizes, tasks, params, output_dir

For every cluster size (1, 2, 4, 8 workers):
  - starts the Spark worker daemon on the first n worker droplets and stops the rest,
  - waits until the Spark master reports exactly n alive workers,
  - runs each benchmark task `reps` times via spark-submit (same dataset, same params),
    measuring wall-clock execution time of the Spark job,
  - saves every run to disk immediately.

Finally it computes mean/median execution time, Speedup = T1/Tn, Efficiency = Speedup/n
and writes summary JSON / CSV / Markdown.
"""
import csv
import json
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

CFG_PATH = Path("/opt/sparkapp/bench_config.json")
SSH_OPTS = [
    "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
    "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=10", "-o", "BatchMode=yes",
    "-i", "/root/.ssh/id_ed25519",
]
SCRIPTS = {
    "kmeans": "task_kmeans.py",
    "classification": "task_classification.py",
    "fpgrowth": "task_fpgrowth.py",
    "timeagg": "task_timeagg.py",
}


def ssh_run(ip, cmd, timeout=90):
    return subprocess.run(["ssh"] + SSH_OPTS + [f"root@{ip}", cmd], capture_output=True, text=True, timeout=timeout)


def is_worker_up(ip):
    p = ssh_run(ip, "pgrep -f 'deploy[.]worker' >/dev/null && echo UP || echo DOWN")
    return "UP" in (p.stdout or "")


def start_worker(ip, master_url):
    ssh_run(ip, f"/opt/spark/sbin/start-worker.sh {master_url} >/dev/null 2>&1 || true", timeout=60)


def stop_worker(ip):
    ssh_run(ip, "pkill -f 'deploy[.]worker' || true", timeout=60)


def master_json(master_private):
    with urllib.request.urlopen(f"http://{master_private}:8080/json/", timeout=15) as r:
        return json.loads(r.read().decode())


def wait_for_workers(master_private, n, timeout=180):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            d = master_json(master_private)
            alive = d.get("aliveworkers", 0)
            active_apps = len(d.get("activeapps", []))
            if alive == n and active_apps == 0:
                print(f"  master confirms {alive} alive workers ({d.get('cores')} cores)", flush=True)
                return True
            last = (alive, active_apps)
        except Exception as e:
            last = str(e)[:100]
        time.sleep(4)
    print(f"  wait_for_workers timeout, last={last}", flush=True)
    return False


def run_bench_job(task, out_uri, params, timeout=3600):
    script = f"/opt/sparkapp/spark_jobs/{SCRIPTS[task]}"
    cmd = [
        sys.executable, "/opt/sparkapp/scripts/bench_runner.py", script,
        "--input", CFG["prepared_path"], "--format", "parquet",
        "--output", out_uri, "--params", json.dumps(params),
    ]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    wall = round(time.time() - t0, 2)
    for line in reversed((p.stdout or "").splitlines()):
        if line.startswith("BENCH_RESULT:"):
            res = json.loads(line[len("BENCH_RESULT:"):])
            res["wall_seconds"] = wall
            return res
    return {"rc": p.returncode, "seconds": wall, "wall_seconds": wall, "tail": (p.stdout + p.stderr)[-1200:]}


CFG = json.loads(CFG_PATH.read_text())


def main():
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(CFG.get("output_dir", "/opt/sparkapp/benchmark_results"))
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_path = out_dir / f"runs_{stamp}.json"
    sizes = CFG.get("sizes", [1, 2, 4, 8])
    reps = int(CFG.get("reps", 3))
    tasks = CFG.get("tasks", ["kmeans", "classification"])
    params_all = CFG.get("params", {})
    workers = CFG["workers"]
    master_private = CFG["master_private"]
    master_url = CFG.get("spark_master_url", f"spark://{master_private}:7077")
    bucket = CFG["bucket"]

    results = []
    for n in sizes:
        print(f"\n=== Cluster size: {n} worker(s) ===", flush=True)
        for idx, w in enumerate(workers, start=1):
            up = is_worker_up(w["private"])
            if idx <= n and not up:
                start_worker(w["private"], master_url)
                print(f"  started {w['name']}", flush=True)
            elif idx > n and up:
                stop_worker(w["private"])
                print(f"  stopped {w['name']}", flush=True)
        wait_for_workers(master_private, n)
        # small settle time
        time.sleep(3)
        for task in tasks:
            params = params_all.get(task, {})
            for rep in range(1, reps + 1):
                out_uri = f"s3a://{bucket}/results/bench/{stamp}/{task}-w{n}-r{rep}"
                print(f"  running {task} workers={n} rep={rep} ...", flush=True)
                res = run_bench_job(task, out_uri, params)
                ok = res.get("rc") == 0
                row = {
                    "task": task, "workers": n, "rep": rep,
                    "seconds": res.get("seconds"), "wall_seconds": res.get("wall_seconds"),
                    "rc": res.get("rc"), "ok": ok, "output": out_uri,
                    "error_tail": None if ok else (res.get("tail") or "")[-800:],
                }
                results.append(row)
                raw_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
                print(f"  -> {task} w={n} r={rep}: {row['seconds']}s ok={ok}"
                      + ("" if ok else " | " + (row["error_tail"] or "")[-300:]), flush=True)

    # ---------------- aggregation ----------------
    summary = {"generated_at": stamp, "prepared_path": CFG["prepared_path"], "params": params_all,
               "reps": reps, "sizes": sizes, "tasks": tasks, "runs": results}
    rows_md = ["| Task | Workers | Runs | Mean (s) | Median (s) | Min (s) | Max (s) | Speedup (mean) | Efficiency (mean) | Speedup (median) | Efficiency (median) |",
               "|---|---|---|---|---|---|---|---|---|---|---|"]
    rows_csv = []
    for task in tasks:
        ok_runs = [r for r in results if r["task"] == task and r["ok"]]
        if not ok_runs:
            continue
        base_vals = [r["seconds"] for r in ok_runs if r["workers"] == min(sizes)]
        if not base_vals:
            continue
        base_mean, base_median = statistics.mean(base_vals), statistics.median(base_vals)
        task_rows = []
        for n in sizes:
            vals = [r["seconds"] for r in ok_runs if r["workers"] == n]
            if not vals:
                continue
            mean_v, median_v = statistics.mean(vals), statistics.median(vals)
            row = {
                "task": task, "workers": n, "runs": len(vals),
                "mean_sec": round(mean_v, 2), "median_sec": round(median_v, 2),
                "min_sec": round(min(vals), 2), "max_sec": round(max(vals), 2),
                "speedup_mean": round(base_mean / mean_v, 3),
                "efficiency_mean": round((base_mean / mean_v) / n, 3),
                "speedup_median": round(base_median / median_v, 3),
                "efficiency_median": round((base_median / median_v) / n, 3),
            }
            task_rows.append(row)
            rows_csv.append(row)
            rows_md.append(f"| {task} | {n} | {row['runs']} | {row['mean_sec']} | {row['median_sec']} | {row['min_sec']} | {row['max_sec']} | {row['speedup_mean']} | {row['efficiency_mean']} | {row['speedup_median']} | {row['efficiency_median']} |")
        summary[task] = task_rows

    (out_dir / f"summary_{stamp}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    with open(out_dir / f"table_{stamp}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows_csv[0].keys()) if rows_csv else ["task"])
        w.writeheader()
        for r in rows_csv:
            w.writerow(r)
    md = "\n".join(rows_md)
    (out_dir / f"table_{stamp}.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)

    # leave the service with 2 workers running
    for idx, w in enumerate(workers, start=1):
        up = is_worker_up(w["private"])
        if idx <= 2 and not up:
            start_worker(w["private"], master_url)
    wait_for_workers(master_private, 2, timeout=120)
    print("BENCH_DONE", flush=True)


if __name__ == "__main__":
    main()
