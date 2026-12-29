"""Time-based aggregation task (Spark SQL / DataFrames).

Aggregates trips by hour of day and by date, and builds a day-of-week x hour
heatmap. Requires a timestamp/date column (auto-detected if not provided).
"""
import time

from pyspark.sql import functions as F

from common import (
    clean_num,
    finish,
    get_spark,
    parse_args,
    read_input,
    write_csv_rows,
)


def main():
    t0 = time.time()
    args = parse_args()
    p = args.params
    spark = get_spark("task-timeagg")
    df = read_input(spark, args.input, args.format)

    ts_col = p.get("time_column")
    if not ts_col or ts_col not in df.columns:
        cands = [f.name for f in df.schema.fields if f.dataType.simpleString().startswith("timestamp") or f.dataType.simpleString() == "date"]
        pref = [c for c in cands if any(k in c.lower() for k in ("pickup", "datetime", "timestamp", "date", "time"))]
        ts_col = (pref or cands or [None])[0]
    if not ts_col:
        raise ValueError("No timestamp/date column found: time-based aggregation is not applicable.")

    base = (
        df.withColumn("_ts", F.col(ts_col).cast("timestamp"))
        .withColumn("hour", F.hour("_ts"))
        .withColumn("dow", F.dayofweek("_ts"))
        .withColumn("date", F.to_date("_ts"))
        .filter(F.col("_ts").isNotNull())
    )

    # Build metric aggregations only for the columns that exist
    metric_cols = [c for c in ("fare_amount", "tip_amount", "trip_distance", "duration_min", "total_amount") if c in df.columns]

    def agg_exprs():
        aggs = [F.count("*").alias("trips")]
        for c in metric_cols:
            aggs.append(F.avg(F.col(c)).alias(f"avg_{c}"))
        if "total_amount" in df.columns:
            aggs.append(F.sum(F.col("total_amount")).alias("sum_total_amount"))
        return aggs

    # ---- hourly (0-23) ----
    hourly_df = base.groupBy("hour").agg(*agg_exprs()).orderBy("hour")
    hourly = []
    for r in hourly_df.collect():
        d = {"hour": int(r["hour"]), "trips": int(r["trips"])}
        for c in metric_cols:
            d[f"avg_{c}"] = clean_num(r[f"avg_{c}"])
        if "total_amount" in df.columns:
            d["sum_total_amount"] = clean_num(r["sum_total_amount"])
        hourly.append(d)

    # ---- daily ----
    daily_df = base.groupBy("date").agg(*agg_exprs()).orderBy("date")
    daily = []
    for r in daily_df.limit(400).collect():
        d = {"date": str(r["date"]), "trips": int(r["trips"])}
        for c in metric_cols:
            d[f"avg_{c}"] = clean_num(r[f"avg_{c}"])
        if "total_amount" in df.columns:
            d["sum_total_amount"] = clean_num(r["sum_total_amount"])
        daily.append(d)

    # ---- heatmap dow x hour ----
    hm_rows = base.groupBy("dow", "hour").count().collect()
    dows = [1, 2, 3, 4, 5, 6, 7]
    hours = list(range(24))
    matrix = [[0 for _ in hours] for _ in dows]
    for r in hm_rows:
        try:
            matrix[int(r["dow"]) - 1][int(r["hour"])] = int(r["count"])
        except Exception:
            pass

    peak = max(hourly, key=lambda x: x["trips"]) if hourly else None
    busiest_day = max(daily, key=lambda x: x["trips"]) if daily else None

    # Save CSVs to storage
    if hourly:
        cols = ["hour", "trips"] + [f"avg_{c}" for c in metric_cols] + (["sum_total_amount"] if "total_amount" in df.columns else [])
        write_csv_rows(spark, args.output, "hourly_summary.csv", hourly, cols)
    if daily:
        cols = ["date", "trips"] + [f"avg_{c}" for c in metric_cols] + (["sum_total_amount"] if "total_amount" in df.columns else [])
        write_csv_rows(spark, args.output, "daily_summary.csv", daily, cols)

    summary = {
        "type": "time_aggregation",
        "time_column": ts_col,
        "metric_columns": metric_cols,
        "hourly": hourly,
        "daily": daily,
        "heatmap": {"dows": dows, "hours": hours, "counts": matrix},
        "peak_hour": peak,
        "busiest_day": busiest_day,
        "artifacts": ["hourly_summary.csv", "daily_summary.csv"],
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
