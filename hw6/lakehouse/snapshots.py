from datetime import datetime, timezone

from pyspark.sql import functions as F

from . import common

SKILLS = ["skill1", "skill2", "skill3"]
TOP = 10


def ts(millis):
    return datetime.fromtimestamp(millis / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def print_history(table):
    common.title(f"{common.GOLD} snapshots (metadata: inspect.snapshots)")
    for row in table.inspect.snapshots().to_pylist():
        summary = dict(row["summary"])
        print(f"  {row['committed_at']}  snapshot_id {row['snapshot_id']}  parent {row['parent_id']}  "
              f"operation {row['operation']}  added-records {summary.get('added-records', 0)}  "
              f"deleted-records {summary.get('deleted-records', 0)}  total-records {summary.get('total-records')}")
    common.title(f"{common.GOLD} history (metadata log: snapshot-log)")
    for entry in table.history():
        print(f"  {ts(entry.timestamp_ms)}  snapshot_id {entry.snapshot_id}")
    common.title(f"{common.GOLD} refs (branches and tags)")
    for name, ref in sorted(table.refs().items()):
        print(f"  {name:<6} {ref.snapshot_ref_type.value:<6} snapshot_id {ref.snapshot_id}")
    common.title(f"{common.GOLD} metadata file")
    print(f"  {table.metadata_location}")


def keyed(df, alias):
    return df.select(
        "k", *[F.coalesce(F.col(c), F.lit("")).alias(c) for c in SKILLS],
        F.col("salary_vacancies").alias(f"{alias}_n"),
        F.col("median_salary").alias(f"{alias}_median"),
    )


def compare(old, new):
    joined = keyed(old, "hw3").join(keyed(new, "new"), ["k", *SKILLS], "full_outer").cache()
    common.title(f"version '{common.HW3_TAG}' (min 30) vs current (min 10)")
    joined.groupBy("k").agg(
        F.count("*").alias("stacks"),
        F.count("hw3_median").alias("median_hw3"),
        F.count("new_median").alias("median_new"),
        F.count(F.when(F.col("hw3_median").isNull() & F.col("new_median").isNotNull(), 1)).alias("appeared"),
        F.count(F.when(F.col("hw3_median").isNotNull() & F.col("new_median").isNull(), 1)).alias("disappeared"),
        F.count(F.when(F.col("hw3_median") != F.col("new_median"), 1)).alias("changed"),
        F.count(F.when(F.col("hw3_n") != F.col("new_n"), 1)).alias("n_changed"),
    ).orderBy("k").show()
    return joined


def top_tables(old, new):
    for k, name in ((1, "skills"), (2, "pairs"), (3, "triples")):
        keys = SKILLS[:k]
        for label, df in ((f"{common.HW3_TAG} (min 30)", old), ("current (min 10)", new)):
            common.title(f"top-{TOP} {name} by median salary, version {label}")
            df.filter((F.col("k") == k) & F.col("median_salary").isNotNull()).orderBy(
                F.desc("median_salary"), F.desc("salary_vacancies"), *keys
            ).select(*keys, "salary_vacancies", "salary_employers", "median_salary").show(TOP, truncate=False)


def main():
    cat = common.catalog()
    spark = common.spark("hw6-snapshots")
    table = cat.load_table(common.GOLD)
    print_history(table)

    tagged = table.snapshot_by_name(common.HW3_TAG)
    current = table.current_snapshot()
    print(f"\nread version by tag '{common.HW3_TAG}': snapshot_id {tagged.snapshot_id}")
    print(f"read current version: snapshot_id {current.snapshot_id}")
    old = common.read_table(spark, table, snapshot_id=tagged.snapshot_id).cache()
    new = common.read_table(spark, table, snapshot_id=current.snapshot_id).cache()
    for label, df in ((common.HW3_TAG, old), ("current", new)):
        rule = [r[0] for r in df.select("min_salary_vacancies").distinct().collect()]
        print(f"  {label:<8} rows {df.count():,}, min_salary_vacancies {rule}")

    compare(old, new)
    top_tables(old, new)
    spark.stop()


if __name__ == "__main__":
    main()
