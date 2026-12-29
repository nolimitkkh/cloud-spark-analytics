"""Data preparation job.

Computes a full data profile (rows, columns, types, missing values, distinct
counts, numeric min/max/mean/median/stddev, size), applies the selected
cleaning operations, and saves the prepared dataset as Parquet.
"""
import time

from pyspark.sql import functions as F

from common import (
    clean_num,
    df_preview,
    finish,
    full_stats,
    get_spark,
    is_numeric,
    parse_args,
    path_size_bytes,
    quote_col,
    read_input,
    snake_case,
    write_json,
)


def C(name):
    return F.col(quote_col(name))


def rename_columns(df, used):
    mapping = {}
    new_names = []
    counts = {}
    for c in df.columns:
        base = snake_case(c)
        n = counts.get(base, 0)
        counts[base] = n + 1
        new = base if n == 0 else f"{base}_{n + 1}"
        mapping[c] = new
        new_names.append(new)
    new_df = df.toDF(*new_names)
    used.add("rename_columns")
    return new_df, mapping


def filter_range(df, op):
    col = op.get("column")
    if col and col not in df.columns and snake_case(col) in df.columns:
        col = snake_case(col)  # columns may have been renamed to snake_case above
    if not col or col not in df.columns:
        return df, {"skipped": f"column '{op.get('column')}' not found"}
    cond = None
    if op.get("min") is not None:
        cond = C(col) >= F.lit(op["min"])
    if op.get("max") is not None:
        c2 = C(col) <= F.lit(op["max"])
        cond = c2 if cond is None else (cond & c2)
    if cond is None:
        return df, {"skipped": "no min/max given"}
    return df.filter(cond), {"column": col, "min": op.get("min"), "max": op.get("max")}


def fill_missing(df, op, nulls):
    cols = op.get("columns") or df.columns
    replacements = {}
    filled = {}
    for c in cols:
        if c not in df.columns or nulls.get(c, 0) == 0:
            continue
        field = next((f for f in df.schema.fields if f.name == c), None)
        if field is None:
            continue
        if is_numeric(field.dataType):
            try:
                med = df.approxQuantile([c], [0.5], 0.01)
                val = med[0][0] if med and med[0] else None
            except Exception:
                val = None
            if val is None or val != val:
                row = df.agg(F.avg(C(c)).alias("m")).collect()[0]
                val = row["m"]
            if val is not None:
                replacements[c] = float(val)
                filled[c] = {"method": "median", "value": clean_num(float(val)), "count": nulls.get(c, 0)}
        elif field.dataType.simpleString() == "string":
            replacements[c] = "Unknown"
            filled[c] = {"method": "constant", "value": "Unknown", "count": nulls.get(c, 0)}
    if replacements:
        df = df.fillna(replacements)
    return df, {"filled": filled}


def drop_missing(df, op):
    cols = op.get("columns")
    if cols:
        cols = [c for c in cols if c in df.columns]
        return df.dropna(subset=cols), {"subset": cols}
    return df.dropna(), {"subset": "all columns"}


def derive_features(df, op):
    added = []
    schema = {f.name: f.dataType for f in df.schema.fields}
    # ---------- time features ----------
    time_col = op.get("time_column")
    if not time_col:
        cands = [
            f.name
            for f in df.schema.fields
            if f.dataType.simpleString().startswith("timestamp") or f.dataType.simpleString() == "date"
        ]
        pref = [c for c in cands if any(k in c.lower() for k in ("pickup", "datetime", "timestamp", "date", "time"))]
        time_col = (pref or cands or [None])[0]
    if time_col and time_col in df.columns:
        ts = C(time_col)
        if "hour" not in df.columns:
            df = df.withColumn("hour", F.hour(ts))
            added.append("hour")
        if "day_of_week" not in df.columns:
            df = df.withColumn("day_of_week", F.dayofweek(ts))
            added.append("day_of_week")
        if "is_weekend" not in df.columns:
            df = df.withColumn("is_weekend", F.dayofweek(ts).isin(1, 7).cast("int"))
            added.append("is_weekend")
        if "event_date" not in df.columns:
            df = df.withColumn("event_date", F.to_date(ts))
            added.append("event_date")

    # ---------- taxi-specific features (only when the columns exist) ----------
    if "fare_amount" in df.columns and "tip_amount" in df.columns:
        if "tipped" not in df.columns:
            df = df.withColumn("tipped", (C("tip_amount") > 0).cast("int"))
            added.append("tipped")
        if "tip_pct" not in df.columns:
            df = df.withColumn(
                "tip_pct",
                F.when(C("fare_amount") > 0, C("tip_amount") / C("fare_amount") * 100.0).otherwise(F.lit(0.0)),
            )
            added.append("tip_pct")
    pickup = next((c for c in df.columns if "pickup" in c.lower() and schema.get(c) is not None), None)
    dropoff = next((c for c in df.columns if "dropoff" in c.lower() and schema.get(c) is not None), None)
    if pickup and dropoff and "duration_min" not in df.columns:
        if df.schema[pickup].dataType.simpleString().startswith("timestamp") and df.schema[dropoff].dataType.simpleString().startswith("timestamp"):
            secs = F.unix_timestamp(C(dropoff)) - F.unix_timestamp(C(pickup))
            df = df.withColumn("duration_min", secs / 60.0)
            added.append("duration_min")
    if "trip_distance" in df.columns and "duration_min" in df.columns and "speed_mph" not in df.columns:
        df = df.withColumn(
            "speed_mph",
            F.when(C("duration_min") > 0, C("trip_distance") / (C("duration_min") / 60.0)).otherwise(F.lit(0.0)),
        )
        added.append("speed_mph")
    return df, {"added_columns": added, "time_column": time_col}


def main():
    t0 = time.time()
    args = parse_args()
    spark = get_spark("data-preparation")
    df = read_input(spark, args.input, args.format)

    size_bytes = args.params.get("size_bytes") or path_size_bytes(spark, args.input)

    # ---------------- BEFORE profile (>= 5 measures) ----------------
    before = full_stats(spark, df, size_bytes=size_bytes)
    nulls = {c["name"]: c["null_count"] for c in before["columns"]}
    rows_before = before["rows"]

    # ---------------- Apply selected operations ----------------
    operations = args.params.get("operations") or []
    log = []
    for op in operations:
        kind = op.get("type")
        r0 = df.count()
        if kind == "rename_columns":
            before_cols = list(df.columns)
            df, details = rename_columns(df, set())
            remap = {before_cols[i]: df.columns[i] for i in range(len(df.columns))}
            nulls = {remap.get(k, k): v for k, v in nulls.items()}
        elif kind == "filter_range":
            df, details = filter_range(df, op)
        elif kind == "fill_missing":
            df, details = fill_missing(df, op, nulls)
        elif kind == "drop_missing":
            df, details = drop_missing(df, op)
        elif kind == "drop_duplicates":
            subset = op.get("columns")
            if subset:
                subset = [c for c in subset if c in df.columns]
                df = df.dropDuplicates(subset)
            else:
                df = df.dropDuplicates()
            details = {"subset": subset or "all columns"}
        elif kind == "derive_features":
            df, details = derive_features(df, op)
        else:
            details = {"skipped": f"unknown operation '{kind}'"}
        r1 = df.count()
        log.append(
            {
                "operation": kind,
                "details": details,
                "rows_before": int(r0),
                "rows_after": int(r1),
                "rows_removed": int(r0 - r1),
            }
        )

    # ---------------- AFTER summary ----------------
    cols = df.columns
    after_aggs = []
    for i, c in enumerate(cols):
        after_aggs.append(F.sum(C(c).isNull().cast("int")).alias(f"n_{i}"))
    after_row = df.agg(*after_aggs).collect()[0] if after_aggs else None
    rows_after = int(df.count())
    after_nulls = {}
    if after_row is not None:
        for i, c in enumerate(cols):
            n = int(after_row[f"n_{i}"] or 0)
            after_nulls[c] = {
                "null_count": n,
                "null_pct": round(100.0 * n / rows_after, 2) if rows_after else 0.0,
            }

    # ---------------- Save prepared data (Parquet) ----------------
    prepared_path = args.output.rstrip("/") + "/prepared"
    df.write.mode("overwrite").parquet(prepared_path)

    summary = {
        "type": "preparation",
        "before": before,
        "after": {
            "rows": rows_after,
            "cols": len(cols),
            "rows_removed_total": int(rows_before - rows_after),
            "nulls": after_nulls,
            "dtypes_summary": before["dtypes_summary"] if not operations else None,
        },
        "operations": log,
        "preview": df_preview(df, 10),
        "prepared_path": prepared_path,
        "source_format": args.format,
        "source_size_bytes": size_bytes,
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
