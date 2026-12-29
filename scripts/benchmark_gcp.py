"""Performance evaluation on Google Cloud Dataproc.

For every cluster size (default 1, 2, 4, 8 workers) this script:
  1. creates a Dataproc cluster with that many workers,
  2. submits each benchmark task `--reps` times (same dataset, same parameters),
     measuring wall-clock job execution time (submit -> terminal state, excluding
     cluster start-up and data upload),
  3. deletes the cluster,
and finally computes mean/median, Speedup = T1/Tn, Efficiency = Speedup/n,
saves JSON/CSV/Markdown tables and a chart.

Run it with the gcloud CLI available (in WSL: /home/l0ffytaro/google-cloud-sdk/bin/gcloud):
    python scripts/benchmark_gcp.py \
        --project <project> --bucket <bucket> --input gs://<bucket>/results/<prepare_job>/prepared
"""
import argparse
import csv
import json
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_PARAMS = {
    "kmeans": {"k": 4, "max_iter": 12},
    "classification": {"num_trees": 50, "max_depth": 6, "max_rows": 300000},
}
SCRIPTS = {
    "kmeans": "task_kmeans.py",
    "classification": "task_classification.py",
    "fpgrowth": "task_fpgrowth.py",
    "timeagg": "task_timeagg.py",
}


def run(cmd, check=True, capture=True):
    p = subprocess.run(cmd, capture_output=capture, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"command failed ({p.returncode}): {' '.join(cmd)}\n{p.stdout}\n{p.stderr}")
    return p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gcloud", default="/home/l0ffytaro/google-cloud-sdk/bin/gcloud")
    ap.add_argument("--project", required=True)
    ap.add_argument("--region", default="us-central1")
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--input", required=True, help="prepared dataset URI (gs://.../prepared)")
    ap.add_argument("--sizes", nargs="+", type=int, default=[1, 2, 4, 8])
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--tasks", nargs="+", default=["kmeans", "classification"])
    ap.add_argument("--master-machine", default="e2-standard-2")
    ap.add_argument("--worker-machine", default="e2-standard-2")
    ap.add_argument("--image", default="2.2-debian12")
    ap.add_argument("--prefix", default="spark-bench")
    ap.add_argument("--keep-cluster", action="store_true")
    ap.add_argument("--out-dir", default=str(Path(__file__).resolve().parent / "benchmark_results"))
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    raw_path = out_dir / f"runs_{stamp}.json"

    results = []  # {task, workers, rep, seconds, status, job_id}
    for n in args.sizes:
        cluster = f"{args.prefix}-{n}"
        print(f"\n=== cluster {cluster}: 1 master + {n} workers ({args.worker_machine}) ===", flush=True)
        # delete leftovers with the same name
        run([args.gcloud, "dataproc", "clusters", "delete", cluster, f"--region={args.region}", "--quiet"], check=False)
        t_create = time.time()
        run([
            args.gcloud, "dataproc", "clusters", "create", cluster,
            f"--region={args.region}",
            f"--num-workers={n}",
            f"--master-machine-type={args.master_machine}",
            f"--worker-machine-type={args.worker_machine}",
            f"--image-version={args.image}",
            "--quiet",
        ])
        print(f"cluster ready in {time.time() - t_create:.0f}s", flush=True)

        try:
            for task in args.tasks:
                params = DEFAULT_PARAMS.get(task, {})
                script_uri = f"gs://{args.bucket}/code/{SCRIPTS[task]}"
                for rep in range(1, args.reps + 1):
                    out_uri = f"gs://{args.bucket}/results/bench/{stamp}/{task}-w{n}-r{rep}"
                    cmd = [
                        args.gcloud, "dataproc", "jobs", "submit", "pyspark", script_uri,
                        f"--cluster={cluster}",
                        f"--region={args.region}",
                        f"--py-files=gs://{args.bucket}/code/common.py",
                        "--async",
                        "--",
                        "--input", args.input,
                        "--format", "parquet",
                        "--output", out_uri,
                        "--params", json.dumps(params),
                    ]
                    t0 = time.time()
                    p = run(cmd)
                    job_id = None
                    for line in (p.stdout or "").splitlines():
                        line = line.strip()
                        if line.startswith("Job [") and "submitted" in line:
                            job_id = line.split("[", 1)[1].split("]", 1)[0]
                    if not job_id:
                        # fallback: describe by listing last job is not reliable; fail clearly
                        raise RuntimeError(f"could not parse job id from: {p.stdout} {p.stderr}")
                    # poll until terminal state
                    state = ""
                    details = ""
                    while True:
                        time.sleep(2)
                        d = run([args.gcloud, "dataproc", "jobs", "describe", job_id,
                                 f"--region={args.region}", "--format=json"], check=False)
                        try:
                            j = json.loads(d.stdout)
                        except Exception:
                            continue
                        state = (j.get("status") or {}).get("state", "")
                        details = (j.get("status") or {}).get("details", "")
                        if state in ("DONE", "ERROR", "CANCELLED", "ATTEMPT_FAILURE"):
                            break
                    t1 = time.time()
                    secs = round(t1 - t0, 2)
                    ok = state == "DONE"
                    results.append({"task": task, "workers": n, "rep": rep, "seconds": secs, "status": state, "job_id": job_id})
                    raw_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
                    print(f"  {task:15s} workers={n} rep={rep} state={state} time={secs}s {'OK' if ok else details[-300:]}", flush=True)
                    if not ok:
                        print("    details:", details[-800:], flush=True)
        finally:
            if not args.keep_cluster:
                print(f"deleting cluster {cluster} ...", flush=True)
                run([args.gcloud, "dataproc", "clusters", "delete", cluster, f"--region={args.region}", "--quiet"], check=False)

    # ---------------- aggregation ----------------
    summary_rows = []
    summary = {"runs": results, "generated_at": stamp, "input": args.input,
               "master_machine": args.master_machine, "worker_machine": args.worker_machine, "image": args.image}
    for task in args.tasks:
        ok_runs = [r for r in results if r["task"] == task and r["status"] == "DONE"]
        if not ok_runs:
            continue
        base_vals = [r["seconds"] for r in ok_runs if r["workers"] == min(args.sizes)]
        if not base_vals:
            continue
        base_mean = statistics.mean(base_vals)
        base_median = statistics.median(base_vals)
        task_summary = []
        for n in args.sizes:
            vals = [r["seconds"] for r in ok_runs if r["workers"] == n]
            if not vals:
                continue
            mean_v = statistics.mean(vals)
            median_v = statistics.median(vals)
            row = {
                "task": task,
                "workers": n,
                "runs": len(vals),
                "mean_sec": round(mean_v, 2),
                "median_sec": round(median_v, 2),
                "min_sec": round(min(vals), 2),
                "max_sec": round(max(vals), 2),
                "speedup_mean": round(base_mean / mean_v, 3) if mean_v else None,
                "efficiency_mean": round((base_mean / mean_v) / n, 3) if mean_v else None,
                "speedup_median": round(base_median / median_v, 3) if median_v else None,
                "efficiency_median": round((base_median / median_v) / n, 3) if median_v else None,
            }
            task_summary.append(row)
            summary_rows.append(row)
        summary[task] = task_summary

    (out_dir / f"summary_{stamp}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    with open(out_dir / f"table_{stamp}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()) if summary_rows else ["task"])
        w.writeheader()
        for r in summary_rows:
            w.writerow(r)

    # markdown table
    lines = ["| Task | Cluster Size | Runs | Mean (s) | Median (s) | Speedup (mean) | Efficiency (mean) | Speedup (median) | Efficiency (median) |",
             "|---|---|---|---|---|---|---|---|---|"]
    for r in summary_rows:
        lines.append(f"| {r['task']} | {r['workers']} | {r['runs']} | {r['mean_sec']} | {r['median_sec']} | {r['speedup_mean']} | {r['efficiency_mean']} | {r['speedup_median']} | {r['efficiency_median']} |")
    (out_dir / f"table_{stamp}.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))

    # chart
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

        tasks = [t for t in args.tasks if t in summary]
        fig, axes = plt.subplots(1, len(tasks), figsize=(6 * len(tasks), 4.5))
        if len(tasks) == 1:
            axes = [axes]
        for ax, task in zip(axes, tasks):
            rows = summary[task]
            xs = [r["workers"] for r in rows]
            ax.plot(xs, [r["mean_sec"] for r in rows], marker="o", label="execution time (s)")
            ax.set_xlabel("workers"); ax.set_ylabel("mean execution time (s)")
            ax.set_title(f"{task}: execution time vs cluster size")
            ax.set_xticks(xs)
            ax.grid(True, alpha=0.3)
            ax2 = ax.twinx()
            ax2.plot(xs, [r["speedup_mean"] for r in rows], marker="s", color="tab:red", label="speedup")
            ax2.plot(xs, xs, linestyle="--", color="gray", label="ideal speedup")
            ax2.set_ylabel("speedup")
            lines1, labels1 = ax.get_legend_handles_labels()
            lines2, labels2 = ax2.get_legend_handles_labels()
            ax.legend(lines1 + lines2, labels1 + labels2, loc="upper right", fontsize=8)
        fig.tight_layout()
        fig.savefig(out_dir / f"chart_{stamp}.png", dpi=150)
        print("chart saved:", out_dir / f"chart_{stamp}.png")
    except Exception as e:
        print("chart generation skipped:", e)


if __name__ == "__main__":
    main()
