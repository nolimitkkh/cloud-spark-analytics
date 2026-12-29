"""Upload the local NYC TLC parquet files to DigitalOcean Spaces (run in WSL).

Usage:
  /home/l0ffytaro/sparkenv/bin/python scripts/upload_to_spaces.py --dataset-id <id>
Prints the dataset id and total bytes; afterwards run scripts/seed_dataset.py on the master
droplet with the same --dataset-id --skip-download.
"""
import argparse
import json
import sys
import uuid
from pathlib import Path

CONFIG = Path("/home/l0ffytaro/.do_config.json")
PROJECT = Path("/mnt/c/Users/newkk/OneDrive/Documents/uni-4th-1/Cloud and Distributed Systems (SICT 4313)/cloud-spark-analytics")
MONTHS = ["2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset-id", default="")
    args = ap.parse_args()
    cfg = json.loads(CONFIG.read_text())
    import boto3
    from boto3.s3.transfer import TransferConfig
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        region_name=cfg["region"],
        aws_access_key_id=cfg["s3_access_key"],
        aws_secret_access_key=cfg["s3_secret_key"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    ds_id = args.dataset_id or uuid.uuid4().hex[:10]
    total = 0
    tcfg = TransferConfig(multipart_threshold=16 * 1024 * 1024, multipart_chunksize=16 * 1024 * 1024, max_concurrency=4)
    for m in MONTHS:
        local = PROJECT / "data" / "raw" / f"yellow_tripdata_{m}.parquet"
        if not local.exists():
            print("missing local file:", local)
            sys.exit(1)
        key = f"raw/{ds_id}/yellow_tripdata_{m}.parquet"
        s3.upload_file(str(local), cfg["bucket"], key, Config=tcfg)
        total += local.stat().st_size
        print("uploaded", key, local.stat().st_size, "bytes", flush=True)
    print(f"DATASET_ID={ds_id} TOTAL_BYTES={total}")


if __name__ == "__main__":
    main()
