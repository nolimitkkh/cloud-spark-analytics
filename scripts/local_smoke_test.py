"""End-to-end smoke test of the backend + Spark jobs on a small sample file (local mode).

Run from the project root:
    python scripts/local_smoke_test.py
Uses a separate app data dir (data/smoke) so it does not touch the main app DB.
"""
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.environ.setdefault("APP_DATA_DIR", str(ROOT / "data" / "smoke"))
os.environ.setdefault("SPARK_MASTER", "local[2]")
sys.path.insert(0, str(ROOT / "app"))

import backend as be  # noqa: E402


def wait(job_id, timeout=600):
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = be.get_job(job_id)
        if j["status"] in ("completed", "failed"):
            return j
        time.sleep(1.5)
    return be.get_job(job_id)


def main():
    be.init_db()
    sample = ROOT / "data" / "raw" / "sample_200.csv"
    if not sample.exists():
        sample = ROOT / "data" / "raw" / "sample_200k.parquet"
    ds_id = be.upload_dataset(sample.name, sample.read_bytes())
    print("uploaded dataset", ds_id, sample.name)

    j = be.latest_job(ds_id, "inspect")
    j = wait(j["id"])
    print("inspect:", j["status"], j.get("error", "")[-300:] if j["status"] == "failed" else "")
    if j["status"] == "completed":
        s = be.job_summary(j)
        print("  rows:", s["rows"], "cols:", s["cols"], "distinct VENDORID~", s["columns"][0]["distinct_count"])
    else:
        return

    ops = [
        {"type": "rename_columns"},
        {"type": "filter_range", "column": "fare_amount", "min": 0, "max": 500},
        {"type": "filter_range", "column": "trip_distance", "min": 0.01, "max": 200},
        {"type": "fill_missing"},
        {"type": "drop_duplicates"},
        {"type": "derive_features"},
    ]
    pid = be.submit_job(ds_id, "prepare", {"operations": ops})
    jp = wait(pid)
    print("prepare:", jp["status"], (jp.get("error") or "")[-500:] if jp["status"] == "failed" else "")
    if jp["status"] == "completed":
        sp = be.job_summary(jp)
        be.update_dataset(ds_id, prepared_path=sp["prepared_path"], status="prepared")
        print("  rows before/after:", sp["before"]["rows"], sp["after"]["rows"])
        print("  operations:", [(o["operation"], o["rows_removed"]) for o in sp["operations"]])
        print("  preview cols:", list(sp["preview"][0].keys()))
    else:
        return

    tasks = {
        "timeagg": {},
        "classification": {"num_trees": 20, "max_depth": 4, "max_rows": 50000},
        "kmeans": {"k": 4, "max_iter": 5, "silhouette_rows": 10000},
        "fpgrowth": {"min_support": 0.01, "min_confidence": 0.4, "max_rows": 50000},
    }
    for task, params in tasks.items():
        jid = be.submit_job(ds_id, task, params)
        j = wait(jid)
        print(task, ":", j["status"], (j.get("error") or "")[-600:] if j["status"] == "failed" else "")
        if j["status"] == "completed":
            s = be.job_summary(j) or {}
            if task == "classification":
                print("   metrics:", s.get("metrics"))
            elif task == "kmeans":
                print("   silhouette:", s.get("silhouette"), "clusters:", [(c["cluster"], c["count"]) for c in s.get("cluster_profile", [])])
            elif task == "fpgrowth":
                print("   rules:", s.get("rules_total"), "top:", [(" + ".join(r["antecedent"]), " + ".join(r["consequent"])) for r in s.get("top_rules", [])[:3]])
            elif task == "timeagg":
                print("   peak hour:", (s.get("peak_hour") or {}).get("hour"), "days:", len(s.get("daily", [])))
        else:
            print((j.get("error") or "")[-1500:])


if __name__ == "__main__":
    main()
