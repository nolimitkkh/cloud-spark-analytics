"""Association-rule mining task (Spark MLlib FP-Growth).

For the taxi dataset every trip becomes a small "basket" of discretized
attributes (distance bucket, time-of-day bucket, weekday/weekend, passenger
bucket, payment type, tipped or not, fare bucket). For any other dataset the
basket is built from low-cardinality string columns.
"""
import time

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

from common import (
    clean_num,
    finish,
    get_spark,
    parse_args,
    read_input,
    string_columns,
)


def bucket(col, name, cuts, labels):
    """cuts: upper bounds (exclusive) for the first labels; last label for the rest."""
    expr = None
    for upper, lab in zip(cuts, labels[:-1]):
        cond = F.col(col) < upper
        expr = F.when(cond, F.lit(f"{name}={lab}")) if expr is None else expr.when(cond, F.lit(f"{name}={lab}"))
    return expr.otherwise(F.lit(f"{name}={labels[-1]}"))


def main():
    t0 = time.time()
    args = parse_args()
    p = args.params
    spark = get_spark("task-fpgrowth")
    df = read_input(spark, args.input, args.format)

    min_support = float(p.get("min_support", 0.02))
    min_confidence = float(p.get("min_confidence", 0.4))
    max_rows = p.get("max_rows", 1000000)

    taxi_cols = {"trip_distance", "hour", "payment_type", "passenger_count"}
    if taxi_cols.issubset(set(df.columns)):
        mode = "taxi"
        item_cols = [
            bucket("trip_distance", "dist", [2.0, 10.0], ["short", "medium", "long"]).alias("i_dist"),
            F.when(F.col("hour") < 6, F.lit("time=night"))
            .when(F.col("hour") < 12, F.lit("time=morning"))
            .when(F.col("hour") < 18, F.lit("time=afternoon"))
            .otherwise(F.lit("time=evening"))
            .alias("i_time"),
            F.when(F.col("is_weekend") == 1, F.lit("day=weekend")).otherwise(F.lit("day=weekday")).alias("i_day"),
            F.when(F.col("passenger_count") <= 1, F.lit("pax=1"))
            .when(F.col("passenger_count") == 2, F.lit("pax=2"))
            .otherwise(F.lit("pax=3plus"))
            .alias("i_pax"),
            F.when(F.col("payment_type") == 1, F.lit("pay=card"))
            .when(F.col("payment_type") == 2, F.lit("pay=cash"))
            .otherwise(F.lit("pay=other"))
            .alias("i_pay"),
            F.when(F.col("tipped") == 1, F.lit("tip=yes")).otherwise(F.lit("tip=no")).alias("i_tip"),
            bucket("fare_amount", "fare", [10.0, 30.0], ["low", "mid", "high"]).alias("i_fare"),
        ]
        base = df.select(item_cols).dropna()
        items_expr = F.array("i_dist", "i_time", "i_day", "i_pax", "i_pay", "i_tip", "i_fare")
    else:
        mode = "generic"
        cats = []
        for c in string_columns(df):
            nd = df.select(F.countDistinct(c)).collect()[0][0]
            if 2 <= nd <= 20:
                cats.append(c)
        if not cats:
            raise ValueError("FP-Growth needs categorical (low-cardinality string) columns or derived items.")
        cats = cats[:8]
        base = df.dropna(subset=cats)
        items_expr = F.array(*[F.concat(F.lit(c + "="), F.col(c).cast("string")) for c in cats])

    transactions = base.select(items_expr.alias("items")).filter(F.size("items") >= 2)

    total = int(transactions.count())
    if max_rows and total > int(max_rows):
        frac = min(1.0, (int(max_rows) * 1.05) / total)
        transactions = transactions.sample(False, frac, seed=42)
    used = int(transactions.count())
    transactions = transactions.cache()

    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence).fit(transactions)

    rules_df = model.associationRules.orderBy(F.col("confidence").desc(), F.col("lift").desc())
    rules_total = int(rules_df.count())
    top_rules = []
    for r in rules_df.limit(30).collect():
        top_rules.append(
            {
                "antecedent": list(r["antecedent"]),
                "consequent": list(r["consequent"]),
                "confidence": clean_num(r["confidence"]),
                "lift": clean_num(r["lift"]),
                "support": clean_num(r["support"]),
            }
        )

    freq_df = model.freqItemsets.orderBy(F.col("freq").desc())
    top_itemsets = []
    for r in freq_df.limit(20).collect():
        top_itemsets.append({"items": list(r["items"]), "freq": int(r["freq"])})

    summary = {
        "type": "fpgrowth",
        "mode": mode,
        "min_support": min_support,
        "min_confidence": min_confidence,
        "transactions_total": total,
        "transactions_used": used,
        "rules_total": rules_total,
        "top_rules": top_rules,
        "top_itemsets": top_itemsets,
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
