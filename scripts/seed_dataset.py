"""Seed the cloud service with the NYC TLC Yellow Taxi 2025 H1 dataset (runs on the master droplet).

Downloads the 6 monthly Parquet files from the public NYC TLC source, uploads them to
DigitalOcean Spaces under raw/<dataset_id>/, registers the dataset in the service DB,
runs the inspect job and the default preparation job, and waits for completion.

Usage (on the droplet):
    /opt/sparkapp/venv/bin/python /opt/sparkapp/scripts/seed_dataset.py
"""
import argparse
import json
import os
import sys
import time
import urllib.request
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
import cloud  # noqa: E402

MONTHS = ["2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06"]
URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{m}.parquet"


def wait_job(job_id, timeout=1800):
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = be.get_job(job_id)
        if j["status"] in ("completed", "failed"):
            return j
        time.sleep(3)
    return be.get_job(job_id)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset-id", default="")
    ap.add_argument("--skip-download", action="store_true",
                    help="objects were already uploaded to Spaces under raw/<dataset-id>/")
    args = ap.parse_args()
    be.init_db()
    ds_id = args.dataset_id or be.new_id()
    total = 0
    tmp = Path("/tmp/tlc")
    tmp.mkdir(exist_ok=True)
    if not args.skip_download:
        for m in MONTHS:
            name = f"yellow_tripdata_{m}.parquet"
            local = tmp / name
            if not local.exists() or local.stat().st_size < 1_000_000:
                print("downloading", name, flush=True)
                urllib.request.urlretrieve(URL.format(m=m), local)
            total += local.stat().st_size
            rel = f"raw/{ds_id}/{name}"
            if not cloud.exists(rel):
                cloud.upload_file(rel, local)
            print("uploaded", rel, local.stat().st_size, "bytes", flush=True)
    else:
        for name, size in cloud.list_blobs(f"raw/{ds_id}/"):
            if name.endswith(".parquet"):
                total += size
                print("found in Spaces:", name, size, "bytes", flush=True)

    path = f"s3a://{cloud.S3_BUCKET}/raw/{ds_id}/"
    be.add_dataset(
        "NYC TLC Yellow Taxi 2025 H1",
        "yellow_tripdata_2025-01..06.parquet",
        "parquet",
        total,
        path,
        ds_id=ds_id,
    )
    print("dataset registered:", ds_id, path, "size", total, flush=True)

    # 1) inspect
    jid = be.submit_job(ds_id, "inspect", {"size_bytes": total})
    j = wait_job(jid)
    print("inspect job:", jid, j["status"], flush=True)
    if j["status"] == "failed":
        print((j.get("error") or "")[-1500:])
        return
    s = be.job_summary(j) or {}
    print("inspect result: rows=%s cols=%s" % (s.get("rows"), s.get("cols")), flush=True)

    # 2) prepare with the default taxi cleaning operations
    ops = [
        {"type": "rename_columns"},
        {"type": "filter_range", "column": "fare_amount", "min": 0, "max": 500},
        {"type": "filter_range", "column": "trip_distance", "min": 0.01, "max": 200},
        {"type": "filter_range", "column": "tip_amount", "min": 0, "max": 200},
        {"type": "fill_missing"},
        {"type": "drop_duplicates"},
        {"type": "derive_features"},
    ]
    jid = be.submit_job(ds_id, "prepare", {"operations": ops, "size_bytes": total})
    j = wait_job(jid)
    print("prepare job:", jid, j["status"], flush=True)
    if j["status"] == "failed":
        print((j.get("error") or "")[-2500:])
        return
    sp = be.job_summary(j) or {}
    be.update_dataset(ds_id, prepared_path=sp.get("prepared_path"), status="prepared")
    print("prepare result: rows_before=%s rows_after=%s" % (sp["before"]["rows"], sp["after"]["rows"]), flush=True)
    print("prepared_path:", sp.get("prepared_path"), flush=True)
    print("SEED_DONE " + json.dumps({"dataset_id": ds_id, "prepare_job": jid, "prepared_path": sp.get("prepared_path")}))


if __name__ == "__main__":
    main()
