"""Unsupervised learning task (Spark MLlib): K-Means clustering."""
import time

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from common import (
    clean_num,
    finish,
    get_spark,
    numeric_columns,
    parse_args,
    read_input,
)


def default_features(df):
    preferred = [
        "trip_distance",
        "fare_amount",
        "tip_amount",
        "duration_min",
        "passenger_count",
        "tolls_amount",
    ]
    cols = [c for c in preferred if c in df.columns]
    if len(cols) >= 2:
        return cols
    nums = numeric_columns(df)
    return nums[:6]


def main():
    t0 = time.time()
    args = parse_args()
    p = args.params
    spark = get_spark("task-kmeans")
    df = read_input(spark, args.input, args.format)

    features = p.get("features") or default_features(df)
    if len(features) < 2:
        raise ValueError("K-Means needs at least two numeric feature columns.")
    k = int(p.get("k", 4))
    max_iter = int(p.get("max_iter", 12))

    work = df.select([F.col(c).cast("double").alias(c) for c in features])
    work = work.dropna(subset=features)

    max_rows = p.get("max_rows")
    total = int(work.count())
    used = total
    if max_rows and total > int(max_rows):
        frac = min(1.0, (int(max_rows) * 1.05) / total)
        work = work.sample(False, frac, seed=42).cache()
        used = int(work.count())

    assembler = VectorAssembler(inputCols=features, outputCol="features_raw")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
    kmeans = KMeans(featuresCol="features", predictionCol="cluster", k=k, maxIter=max_iter, seed=42)
    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(work)
    pred = model.transform(work).cache()

    km_model = model.stages[-1]
    inertia = float(km_model.summary.trainingCost)

    # Silhouette on a bounded sample (evaluating it on millions of rows is expensive)
    sil_n = int(p.get("silhouette_rows", 50000))
    sil_df = pred
    if used > sil_n:
        frac = min(1.0, (sil_n * 1.05) / used)
        sil_df = pred.sample(False, frac, seed=7)
    try:
        evaluator = ClusteringEvaluator(
            featuresCol="features", predictionCol="cluster", metricName="silhouette", distanceMeasure="squaredEuclidean"
        )
        silhouette = clean_num(evaluator.evaluate(sil_df))
    except Exception:
        silhouette = None

    # Cluster profiles in the original (unscaled) units
    aggs = [F.count("*").alias("count")] + [F.avg(F.col(c)).alias(f"avg_{c}") for c in features]
    prof_rows = pred.groupBy("cluster").agg(*aggs).orderBy("cluster").collect()
    profile = []
    centers = km_model.clusterCenters()
    for r in prof_rows:
        row = {"cluster": int(r["cluster"]), "count": int(r["count"]),
               "share_pct": round(100.0 * int(r["count"]) / used, 2) if used else 0.0}
        for c in features:
            row[f"avg_{c}"] = clean_num(r[f"avg_{c}"])
        row["center_scaled"] = [clean_num(float(x)) for x in centers[int(r["cluster"])]]
        profile.append(row)

    model_path = args.output.rstrip("/") + "/model"
    model_saved = False
    model_error = None
    try:
        model.write().overwrite().save(model_path)
        model_saved = True
    except Exception as e:
        model_error = str(e)[:300]

    summary = {
        "type": "kmeans",
        "features": features,
        "k": k,
        "max_iter": max_iter,
        "rows_total": total,
        "rows_used": used,
        "inertia_training_cost": clean_num(inertia),
        "silhouette": silhouette,
        "silhouette_rows": int(sil_df.count()) if silhouette is not None else 0,
        "cluster_profile": profile,
        "model_saved": model_saved,
        "model_path": model_path if model_saved else None,
        "model_error": model_error,
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
