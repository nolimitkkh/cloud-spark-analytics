"""Download NYC TLC Yellow Taxi monthly Parquet files into data/raw/.

Usage:
    python scripts/download_taxi_data.py --months 2025-01 2025-02 2025-03 2025-04 2025-05 2025-06

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Files:  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_<YYYY-MM>.parquet
"""
import argparse
import pathlib
import urllib.request

BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{m}.parquet"
ROOT = pathlib.Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="+", default=["2025-01"])
    args = ap.parse_args()
    RAW.mkdir(parents=True, exist_ok=True)
    for m in args.months:
        out = RAW / f"yellow_tripdata_{m}.parquet"
        if out.exists() and out.stat().st_size > 1_000_000:
            print("exists", out.name, out.stat().st_size)
            continue
        url = BASE.format(m=m)
        print("downloading", url)
        urllib.request.urlretrieve(url, out)
        print("saved", out.name, out.stat().st_size)


if __name__ == "__main__":
    main()
