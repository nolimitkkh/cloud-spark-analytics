"""Supervised learning task (Spark MLlib).

Default: binary classification predicting `tipped` (tip_amount > 0) for NYC taxi
trips using a Random Forest. Falls back to regression (Linear Regression) when
the target is continuous (> 10 distinct values), and to any usable numeric
column when no taxi-specific target exists.
"""
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
    RegressionEvaluator,
)
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from common import (
    clean_num,
    df_preview,
    finish,
    get_spark,
    is_numeric,
    numeric_columns,
    parse_args,
    read_input,
    to_jsonable,
)


def pick_target(df, params):
    target = params.get("target")
    if target and target in df.columns:
        return df, target
    if "tipped" in df.columns:
        return df, "tipped"
    if "tip_amount" in df.columns:
        df = df.withColumn("tipped", (F.col("tip_amount") > 0).cast("int"))
        return df, "tipped"
    nums = numeric_columns(df)
    cands = [c for c in nums if df.select(F.countDistinct(c)).collect()[0][0] <= 10]
    if cands:
        return df, cands[-1]
    raise ValueError("No suitable target column found. Pass params.target explicitly.")


def main():
    t0 = time.time()
    args = parse_args()
    p = args.params
    spark = get_spark("task-classification")
    df = read_input(spark, args.input, args.format)

    df, target = pick_target(df, p)
    num_cols = numeric_columns(df)

    # Leakage-aware default feature list
    exclude = {target}
    if target == "tipped":
        exclude |= {"tip_amount", "tip_pct", "total_amount"}
    features = p.get("features") or [c for c in num_cols if c not in exclude]
    if not features:
        raise ValueError("No numeric feature columns available.")

    target_is_string = df.schema[target].dataType.simpleString() == "string"
    label_col = "label_idx" if target_is_string else target

    work = df.select([F.col(target).alias(target)] + [F.col(c).cast("double").alias(c) for c in features])
    work = work.dropna(subset=[target] + features)
    if not target_is_string:
        work = work.withColumn(target, F.col(target).cast("double"))

    # Cap the amount of data used for the model so the job stays fast on small clusters
    max_rows = int(p.get("max_rows", 300000))
    total = int(work.count())
    if total > max_rows:
        frac = min(1.0, (max_rows * 1.05) / total)
        # materialise the sampled frame: a long lazy plan (parquet -> project -> sample ->
        # randomSplit -> RandomForest) can otherwise exhaust the driver heap during planning
        work = work.sample(False, frac, seed=42).cache()
    usable = int(work.count())

    # Classification vs regression
    n_classes = int(work.select(F.countDistinct(label_col)).collect()[0][0]) if not target_is_string else int(work.select(F.countDistinct(target)).collect()[0][0])
    is_classification = n_classes <= 10

    train, test = work.randomSplit([0.8, 0.2], seed=42)
    train_n, test_n = int(train.count()), int(test.count())

    stages = []
    if target_is_string:
        stages.append(StringIndexer(inputCol=target, outputCol=label_col, handleInvalid="skip"))
    stages.append(VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip"))

    if is_classification:
        model_step = RandomForestClassifier(
            labelCol=label_col,
            featuresCol="features",
            numTrees=int(p.get("num_trees", 50)),
            maxDepth=int(p.get("max_depth", 6)),
            seed=42,
        )
    else:
        model_step = LinearRegression(featuresCol="features", labelCol=label_col, maxIter=30)
    stages.append(model_step)

    pipe = Pipeline(stages=stages)
    model = pipe.fit(train)
    pred = model.transform(test).cache()

    metrics = {}
    confusion = None
    importances = None
    sample_preds = []

    if is_classification:
        acc = MulticlassClassificationEvaluator(labelCol=label_col, predictionCol="prediction", metricName="accuracy")
        f1 = MulticlassClassificationEvaluator(labelCol=label_col, predictionCol="prediction", metricName="f1")
        wprec = MulticlassClassificationEvaluator(labelCol=label_col, predictionCol="prediction", metricName="weightedPrecision")
        wrec = MulticlassClassificationEvaluator(labelCol=label_col, predictionCol="prediction", metricName="weightedRecall")
        metrics = {
            "accuracy": clean_num(acc.evaluate(pred)),
            "f1": clean_num(f1.evaluate(pred)),
            "weighted_precision": clean_num(wprec.evaluate(pred)),
            "weighted_recall": clean_num(wrec.evaluate(pred)),
            "num_classes": n_classes,
        }
        if n_classes == 2:
            try:
                auc = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderROC")
                metrics["auc_roc"] = clean_num(auc.evaluate(pred))
                aupr = BinaryClassificationEvaluator(labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderPR")
                metrics["auc_pr"] = clean_num(aupr.evaluate(pred))
            except Exception:
                pass
        # Confusion matrix (labels x predicted)
        cm_rows = pred.groupBy(F.col(label_col).alias("actual"), F.col("prediction").alias("pred")).count().collect()
        labels = sorted({int(r["actual"]) if r["actual"] is not None else -1 for r in cm_rows} | {int(r["pred"]) if r["pred"] is not None else -1 for r in cm_rows})
        idx = {v: i for i, v in enumerate(labels)}
        matrix = [[0 for _ in labels] for _ in labels]
        for r in cm_rows:
            a = int(r["actual"]) if r["actual"] is not None else -1
            b = int(r["pred"]) if r["pred"] is not None else -1
            matrix[idx[a]][idx[b]] += int(r["count"])
        confusion = {"labels": labels, "matrix": matrix}
        try:
            rf_model = model.stages[-1]
            arr = rf_model.featureImportances.toArray()
            imp = sorted(
                [{"feature": f, "importance": clean_num(float(v))} for f, v in zip(features, arr)],
                key=lambda x: x["importance"] or 0,
                reverse=True,
            )
            importances = imp[:15]
        except Exception:
            importances = None
        # Target distribution
        dist = work.groupBy(F.col(label_col).cast("int").alias("label")).count().collect()
        target_dist = {str(r["label"]): int(r["count"]) for r in dist}
        # Sample predictions
        cols = [label_col, "prediction"] + features[:3]
        sample_preds = df_preview(pred.select(*cols), 10)
    else:
        rmse = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="rmse")
        mae = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="mae")
        r2 = RegressionEvaluator(labelCol=label_col, predictionCol="prediction", metricName="r2")
        metrics = {
            "rmse": clean_num(rmse.evaluate(pred)),
            "mae": clean_num(mae.evaluate(pred)),
            "r2": clean_num(r2.evaluate(pred)),
        }
        target_dist = None
        cols = [label_col, "prediction"] + features[:3]
        sample_preds = df_preview(pred.select(*cols), 10)

    # Save the fitted model to cloud storage (best effort)
    model_saved = False
    model_path = args.output.rstrip("/") + "/model"
    try:
        model.write().overwrite().save(model_path)
        model_saved = True
    except Exception as e:
        model_error = str(e)[:300]
    else:
        model_error = None

    summary = {
        "type": "supervised_" + ("classification" if is_classification else "regression"),
        "target": target,
        "features": features,
        "rows_available": total,
        "rows_used": usable,
        "train_rows": train_n,
        "test_rows": test_n,
        "target_distribution": target_dist,
        "model": "RandomForestClassifier" if is_classification else "LinearRegression",
        "metrics": metrics,
        "confusion_matrix": confusion,
        "feature_importances": importances,
        "sample_predictions": sample_preds,
        "model_saved": model_saved,
        "model_path": model_path if model_saved else None,
        "model_error": model_error,
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
