"""Run the four Spark analytics tasks on the prepared dataset (runs on the master droplet).

Loads .env from /opt/sparkapp (or project root), finds the latest dataset with prepared data,
submits the four tasks through the service backend and waits for each to finish.
"""
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path("/opt/sparkapp")
if not (ROOT / ".env").exists():
    ROOT = Path(__file__).resolve().parent.parent


def load_env(path):
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


load_env(ROOT / ".env")
sys.path.insert(0, str(ROOT / "app"))
import backend as be  # noqa: E402

TASKS = {
    "classification": {"num_trees": 50, "max_depth": 6, "max_rows": 300000},
    "kmeans": {"k": 4, "max_iter": 12},
    "fpgrowth": {"min_support": 0.02, "min_confidence": 0.4, "max_rows": 1000000},
    "timeagg": {},
}


def wait(job_id, timeout=2400):
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = be.get_job(job_id)
        if j["status"] in ("completed", "failed"):
            return j
        time.sleep(3)
    return be.get_job(job_id)


def main():
    be.init_db()
    ds = None
    for d in be.list_datasets():
        if d.get("prepared_path"):
            ds = d
            break
    if not ds:
        print("No prepared dataset found")
        return
    print("using dataset", ds["id"], ds["name"], ds["prepared_path"], flush=True)
    only = sys.argv[1:] or list(TASKS)
    for task in only:
        jid = be.submit_job(ds["id"], task, TASKS[task])
        j = wait(jid)
        s = be.job_summary(j) or {}
        print(f"\n=== {task}: {j['status']} (elapsed job {s.get('elapsed_sec')}s) ===", flush=True)
        if j["status"] == "failed":
            print((j.get("error") or "")[-1200:], flush=True)
            continue
        if task == "classification":
            print("metrics:", s.get("metrics"), "| target:", s.get("target"), "| rows_used:", s.get("rows_used"))
            print("top importances:", [(x["feature"], x["importance"]) for x in (s.get("feature_importances") or [])[:6]])
            print("confusion:", s.get("confusion_matrix"))
        elif task == "kmeans":
            print("silhouette:", s.get("silhouette"), "inertia:", s.get("inertia_training_cost"), "k:", s.get("k"))
            for c in s.get("cluster_profile", []):
                print("  cluster", c["cluster"], "count", c["count"], "share%", c["share_pct"],
                      {k: v for k, v in c.items() if k.startswith("avg_")})
        elif task == "fpgrowth":
            print("mode:", s.get("mode"), "transactions:", s.get("transactions_used"), "rules:", s.get("rules_total"))
            for r in (s.get("top_rules") or [])[:4]:
                print("  ", " + ".join(r["antecedent"]), "=>", " + ".join(r["consequent"]), "conf", r["confidence"], "lift", r["lift"])
        elif task == "timeagg":
            print("peak hour:", (s.get("peak_hour") or {}).get("hour"), "trips:", (s.get("peak_hour") or {}).get("trips"))
            print("busiest day:", (s.get("busiest_day") or {}).get("date"), "hourly rows:", len(s.get("hourly") or []), "daily rows:", len(s.get("daily") or []))
    print("\nTASKS_DONE")


if __name__ == "__main__":
    main()
