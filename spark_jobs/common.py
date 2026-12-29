"""Shared helpers for all PySpark jobs (cloud-agnostic).

Every job follows the same contract:
  python <job>.py --input <path> --format <parquet|csv|json> --output <dir> --params '<json>'
and writes `summary.json` inside the output directory using the Hadoop FS API,
so it works on local disk, GCS (gs://), S3 (s3://), HDFS, and Databricks Volumes.
"""
import argparse
import csv
import io
import json
import math
import os
import re
import time
from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    NumericType,
    StringType,
    TimestampType,
)


def get_spark(app_name: str) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    master = os.environ.get("SPARK_MASTER")
    if master:  # local testing only; cloud clusters set their own master
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if master and master.startswith("local"):
        # local dev on a laptop: the default 200 shuffle partitions is far too many
        spark.conf.set("spark.sql.shuffle.partitions", str(max(4, spark.sparkContext.defaultParallelism * 2)))
    return spark


def parse_args(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--format", default="parquet")
    ap.add_argument("--output", required=True)
    ap.add_argument("--params", default="{}")
    a = ap.parse_args(argv)
    try:
        a.params = json.loads(a.params) if a.params else {}
    except Exception:
        a.params = {}
    return a


def read_input(spark: SparkSession, path: str, fmt: str):
    fmt = (fmt or "parquet").lower()
    if fmt == "parquet":
        return spark.read.parquet(path)
    if fmt == "csv":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("escape", '"')
            .option("multiLine", "false")
            .csv(path)
        )
    if fmt in ("json", "ndjson"):
        return spark.read.json(path)
    raise ValueError(f"Unsupported format: {fmt}")


def quote_col(name: str) -> str:
    """Backtick-quote a column name for SQL expressions (handles spaces/dots)."""
    return "`" + str(name).replace("`", "``") + "`"


def write_text(spark: SparkSession, output_dir: str, rel_path: str, text: str) -> str:
    """Write a single UTF-8 text file through the Hadoop FS API (cloud-portable)."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    full = output_dir.rstrip("/") + "/" + rel_path.lstrip("/")
    path = jvm.org.apache.hadoop.fs.Path(full)
    fs = path.getFileSystem(hconf)
    if path.getParent() is not None:
        fs.mkdirs(path.getParent())
    out = fs.create(path, True)
    out.write(bytearray(text.encode("utf-8")))
    out.close()
    return full


def write_json(spark: SparkSession, output_dir: str, rel_path: str, obj) -> str:
    return write_text(spark, output_dir, rel_path, json.dumps(obj, indent=2, ensure_ascii=False, default=to_jsonable))


def write_csv_rows(spark: SparkSession, output_dir: str, rel_path: str, rows, columns) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(columns), extrasaction="ignore")
    w.writeheader()
    for r in rows:
        w.writerow({k: to_jsonable(r.get(k)) for k in columns})
    return write_text(spark, output_dir, rel_path, buf.getvalue())


def to_jsonable(v):
    if v is None:
        return None
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        return v
    return v


def clean_num(v, nd=4):
    v = to_jsonable(v)
    if isinstance(v, float):
        return round(v, nd)
    return v


def df_preview(df, n=10):
    rows = df.limit(n).collect()
    out = []
    for r in rows:
        d = r.asDict(recursive=True)
        out.append({k: to_jsonable(v) for k, v in d.items()})
    return out


def path_size_bytes(spark: SparkSession, path: str):
    """Total size in bytes of a file/dir/glob (best effort)."""
    try:
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        p = jvm.org.apache.hadoop.fs.Path(path)
        fs = p.getFileSystem(hconf)
        statuses = fs.globStatus(p)
        if statuses is None:
            return None
        total = 0
        for st in statuses:
            if st.isDirectory():
                it = fs.listFiles(st.getPath(), True)
                while it.hasNext():
                    total += it.next().getLen()
            else:
                total += st.getLen()
        return int(total)
    except Exception:
        return None


def is_numeric(dtype) -> bool:
    return isinstance(dtype, NumericType) and not isinstance(dtype, BooleanType)


def numeric_columns(df):
    return [f.name for f in df.schema.fields if is_numeric(f.dataType)]


def is_datetime_dtype(dtype) -> bool:
    s = dtype.simpleString()
    return s.startswith("timestamp") or s == "date"


def datetime_columns(df):
    return [f.name for f in df.schema.fields if is_datetime_dtype(f.dataType)]


def string_columns(df):
    return [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]


def snake_case(name: str) -> str:
    s = re.sub(r"[^0-9a-zA-Z]+", "_", str(name).strip()).strip("_").lower()
    if not s:
        s = "col"
    if s[0].isdigit():
        s = "c_" + s
    return s


def compute_null_and_distinct(spark_df, columns):
    """One pass: exact null count + approximate distinct count (HyperLogLog, 1% error)."""
    aggs = []
    for i, c in enumerate(columns):
        qc = quote_col(c)
        aggs.append(F.sum(F.col(qc).isNull().cast("int")).alias(f"n_{i}"))
        aggs.append(F.approx_count_distinct(F.col(qc), 0.01).alias(f"d_{i}"))
    if not aggs:
        return {}, {}
    row = spark_df.agg(*aggs).collect()[0]
    nulls = {c: int(row[f"n_{i}"] or 0) for i, c in enumerate(columns)}
    distinct = {c: int(row[f"d_{i}"] or 0) for i, c in enumerate(columns)}
    return nulls, distinct


def compute_numeric_stats(spark_df, num_cols, relative_error=0.01):
    """min, max, mean, stddev and approximate median for numeric columns."""
    stats = {}
    if not num_cols:
        return stats
    aggs = []
    for i, c in enumerate(num_cols):
        qc = quote_col(c)
        aggs += [
            F.min(F.col(qc)).alias(f"min_{i}"),
            F.max(F.col(qc)).alias(f"max_{i}"),
            F.avg(F.col(qc)).alias(f"mean_{i}"),
            F.stddev(F.col(qc)).alias(f"std_{i}"),
        ]
    row = spark_df.agg(*aggs).collect()[0]
    for i, c in enumerate(num_cols):
        stats[c] = {
            "min": clean_num(row[f"min_{i}"]),
            "max": clean_num(row[f"max_{i}"]),
            "mean": clean_num(row[f"mean_{i}"]),
            "stddev": clean_num(row[f"std_{i}"]),
            "median": None,
        }
    try:
        # approxQuantile needs plain column names; skip names that cannot be resolved
        plain = [c for c in num_cols if "." not in c]
        if plain:
            med = spark_df.approxQuantile(plain, [0.5], relative_error)
            for c, m in zip(plain, med):
                if c in stats:
                    stats[c]["median"] = clean_num(m[0] if m else None)
    except Exception:
        pass
    return stats


def full_stats(spark, spark_df, size_bytes=None):
    """The full data profile: rows, cols, dtypes, missing, distinct, numeric stats."""
    t0 = time.time()
    cols = spark_df.columns
    n_rows = int(spark_df.count())
    fields = [(f.name, f.dataType.simpleString()) for f in spark_df.schema.fields]
    dtypes = dict(fields)
    nulls, distinct = compute_null_and_distinct(spark_df, cols)
    num_cols = numeric_columns(spark_df)
    num_stats = compute_numeric_stats(spark_df, num_cols)

    columns_info = []
    dtype_summary = {}
    for c in cols:
        dt = dtypes[c]
        key = dt.split("(")[0] if "(" in dt else dt
        dtype_summary[key] = dtype_summary.get(key, 0) + 1
        info = {
            "name": c,
            "dtype": dt,
            "null_count": nulls.get(c, 0),
            "null_pct": round(100.0 * nulls.get(c, 0) / n_rows, 2) if n_rows else 0.0,
            "distinct_count": distinct.get(c, 0),
        }
        if c in num_stats:
            info.update(num_stats[c])
        columns_info.append(info)

    return {
        "rows": n_rows,
        "cols": len(cols),
        "size_bytes": size_bytes,
        "dtypes_summary": dtype_summary,
        "columns": columns_info,
        "stats_elapsed_sec": round(time.time() - t0, 2),
    }


def finish(spark, args, summary):
    summary["elapsed_sec"] = round(time.time() - summary.get("_t0", time.time()), 2)
    summary.pop("_t0", None)
    write_json(spark, args.output, "summary.json", summary)
    print("RESULT_JSON:" + json.dumps(summary, default=str))
    return summary
