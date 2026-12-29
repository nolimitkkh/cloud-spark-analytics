"""Generate report figures: architecture diagram and benchmark charts.

Usage:
    python scripts/make_figures.py
    python scripts/make_figures.py --summary docs/benchmark/summary.json
"""
import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "docs" / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)


def box(ax, x, y, w, h, title, lines, fc="#E8F0FE", ec="#1A73E8"):
    p = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.05",
                       linewidth=1.6, edgecolor=ec, facecolor=fc)
    ax.add_patch(p)
    ax.text(x + w / 2, y + h - 0.16, title, ha="center", va="top", fontsize=10.5, fontweight="bold", color="#12355B")
    if lines:
        ax.text(x + w / 2, y + h - 0.42, "\n".join(lines), ha="center", va="top", fontsize=8.5, color="#222222")


def arrow(ax, p1, p2, label=None, color="#444444", rad=0.0, both=False):
    style = "<|-|>" if both else "-|>"
    a = FancyArrowPatch(p1, p2, arrowstyle=style, mutation_scale=13, linewidth=1.4, color=color,
                        connectionstyle=f"arc3,rad={rad}", shrinkA=4, shrinkB=4)
    ax.add_patch(a)
    if label:
        mx, my = (p1[0] + p2[0]) / 2, (p1[1] + p2[1]) / 2
        ax.text(mx, my + 0.06, label, ha="center", va="bottom", fontsize=7.8, color=color,
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))


def architecture():
    fig, ax = plt.subplots(figsize=(12.5, 7.4))
    ax.set_xlim(0, 12.5); ax.set_ylim(0, 7.4); ax.axis("off")
    ax.text(6.25, 7.22, "Cloud-Based Parallel Data Processing Service — System Architecture (DigitalOcean)",
            ha="center", va="top", fontsize=13, fontweight="bold", color="#12355B")

    # user + ui + backend
    box(ax, 0.15, 5.0, 1.55, 1.25, "User Browser", ["upload dataset", "select task", "view results"], fc="#F1F3F4", ec="#5F6368")
    box(ax, 2.05, 4.55, 2.85, 1.95, "Streamlit UI  (master :8501)",
        ["Upload & Inspect", "Prepare", "Analytics (4 tasks)", "Jobs & History", "Results & downloads"])
    box(ax, 5.35, 4.55, 3.05, 1.95, "Backend  app/backend.py",
        ["dataset registry + jobs DB (SQLite)", "submit Spark job (spark-submit)", "watch process, read summary.json", "status: queued→running→done/failed"],
        fc="#E6F4EA", ec="#188038")
    box(ax, 9.0, 5.35, 3.3, 1.15, "Metadata DB (SQLite, master)",
        ["datasets(id, name, path, prepared_path…)", "jobs(id, task, status, timestamps, error…)"],
        fc="#FEF7E0", ec="#F9AB00")

    # storage + cluster
    box(ax, 0.6, 1.35, 4.6, 2.2, "DigitalOcean Spaces  s3a://spark-cloud-52b7d544",
        ["raw/<dataset_id>/        uploaded datasets (Parquet/CSV/JSON)",
         "results/<job_id>/        summary.json, model/, CSV/JSON artifacts",
         "results/<job_id>/prepared/   cleaned Parquet dataset",
         "S3-compatible endpoint https://fra1.digitaloceanspaces.com"],
        fc="#E8F0FE", ec="#1A73E8")
    box(ax, 6.05, 1.35, 6.25, 2.2, "Apache Spark 3.5.10 Standalone Cluster on Droplets",
        ["Master droplet 10.114.0.2:7077  (Spark Master + driver + Streamlit app)",
         "Workers: spark-worker-1..8 droplets 10.114.0.3–10  (2 cores / 3 GB each)",
         "Spark jobs: inspect_dataset.py, prepare.py, task_classification.py,",
         "task_kmeans.py, task_fpgrowth.py, task_timeagg.py (PySpark + MLlib)"],
        fc="#F3E8FD", ec="#7B1FA2")

    arrow(ax, (1.70, 5.62), (2.05, 5.62), "HTTPS")
    arrow(ax, (4.90, 5.62), (5.35, 5.62), "REST / session")
    arrow(ax, (7.40, 6.50), (9.00, 6.50), "SQL", color="#F9AB00", rad=0.0)
    arrow(ax, (5.35, 4.85), (2.30, 3.55), "1. upload bytes (boto3)", rad=0.12)
    arrow(ax, (4.20, 3.55), (1.70, 4.55), "5. artifacts → UI", rad=-0.12, color="#1A73E8")
    arrow(ax, (6.85, 4.55), (6.55, 3.55), "2. spark-submit --master spark://10.114.0.2:7077", color="#188038")
    arrow(ax, (5.20, 2.45), (6.05, 2.45), "3. s3a:// read / write", both=True, color="#7B1FA2")
    arrow(ax, (8.60, 3.55), (8.60, 4.55), "4. summary.json → DB", color="#188038")

    # legend / flow strip
    ax.text(0.15, 0.75,
            "Cloud data flow:  User uploads dataset → stored in Spaces (raw/) → inspect/prepare/analytics Spark jobs read from Spaces and write to Spaces (results/) "
            "→ status & results appear in the UI.",
            fontsize=8.6, color="#333333")
    ax.text(0.15, 0.45,
            "Cloud services:  DigitalOcean Droplets (compute), DigitalOcean Spaces (object storage, S3 API), systemd (service), ufw (firewall: 22, 8501, VPC 10.0.0.0/8).",
            fontsize=8.6, color="#333333")
    fig.tight_layout()
    out = FIG_DIR / "architecture.png"
    fig.savefig(out, dpi=160)
    plt.close(fig)
    print("saved", out)


def benchmark_charts(summary_path):
    summary = json.loads(Path(summary_path).read_text())
    tasks = summary.get("tasks") or [k for k in ("kmeans", "classification") if k in summary]
    fig, axes = plt.subplots(1, len(tasks), figsize=(6.2 * len(tasks), 4.6))
    if len(tasks) == 1:
        axes = [axes]
    for ax, task in zip(axes, tasks):
        rows = summary.get(task) or []
        if not rows:
            continue
        xs = [r["workers"] for r in rows]
        means = [r["mean_sec"] for r in rows]
        meds = [r["median_sec"] for r in rows]
        ax.bar([str(x) for x in xs], means, color="#8AB4F8", label="mean time (s)")
        ax.plot([str(x) for x in xs], meds, marker="o", color="#1A73E8", label="median time (s)")
        for i, v in enumerate(means):
            ax.text(i, v, f"{v:.1f}", ha="center", va="bottom", fontsize=8)
        ax.set_xlabel("Spark workers")
        ax.set_ylabel("execution time (s)")
        ax.set_title(f"{task}: execution time vs cluster size")
        ax.grid(axis="y", alpha=0.3)
        ax2 = ax.twinx()
        sp = [r["speedup_mean"] for r in rows]
        ax2.plot([str(x) for x in xs], sp, marker="s", color="#D93025", label="speedup (mean)")
        ax2.plot([str(x) for x in xs], xs, linestyle="--", color="#5F6368", label="ideal linear speedup")
        ax2.set_ylabel("speedup = T1 / Tn")
        h1, l1 = ax.get_legend_handles_labels()
        h2, l2 = ax2.get_legend_handles_labels()
        ax.legend(h1 + h2, l1 + l2, loc="upper right", fontsize=7.5)
    fig.tight_layout()
    out1 = FIG_DIR / "benchmark_time_speedup.png"
    fig.savefig(out1, dpi=160)
    plt.close(fig)
    print("saved", out1)

    # efficiency chart
    fig, ax = plt.subplots(figsize=(7.2, 4.3))
    for task in tasks:
        rows = summary.get(task) or []
        if not rows:
            continue
        xs = [r["workers"] for r in rows]
        ax.plot(xs, [r["efficiency_mean"] for r in rows], marker="o", label=f"{task} efficiency (mean)")
        ax.plot(xs, [r["efficiency_median"] for r in rows], marker="x", linestyle=":", label=f"{task} efficiency (median)")
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 2, 4, 8])
    ax.set_xticklabels(["1", "2", "4", "8"])
    ax.set_xlabel("Spark workers")
    ax.set_ylabel("efficiency = speedup / n")
    ax.set_ylim(0, 1.05)
    ax.set_title("Parallel efficiency vs cluster size")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    out2 = FIG_DIR / "benchmark_efficiency.png"
    fig.savefig(out2, dpi=160)
    plt.close(fig)
    print("saved", out2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--summary", default="")
    args = ap.parse_args()
    architecture()
    if args.summary:
        benchmark_charts(args.summary)


if __name__ == "__main__":
    main()
