"""Inspect an uploaded dataset: schema, row count, size and a small preview."""
import time

from common import (
    compute_null_and_distinct,
    df_preview,
    finish,
    get_spark,
    parse_args,
    path_size_bytes,
    read_input,
)


def main():
    t0 = time.time()
    args = parse_args()
    spark = get_spark("inspect-dataset")
    df = read_input(spark, args.input, args.format)

    size = args.params.get("size_bytes") or path_size_bytes(spark, args.input)
    cols = df.columns
    nulls, distinct = compute_null_and_distinct(df, cols)
    n_rows = int(df.count())

    columns = []
    for f in df.schema.fields:
        columns.append(
            {
                "name": f.name,
                "dtype": f.dataType.simpleString(),
                "null_count": nulls.get(f.name, 0),
                "null_pct": round(100.0 * nulls.get(f.name, 0) / n_rows, 2) if n_rows else 0.0,
                "distinct_count": distinct.get(f.name, 0),
            }
        )

    summary = {
        "type": "inspect",
        "rows": n_rows,
        "cols": len(cols),
        "size_bytes": size,
        "columns": columns,
        "preview": df_preview(df, 10),
    }
    summary["_t0"] = t0
    finish(spark, args, summary)
    spark.stop()


if __name__ == "__main__":
    main()
