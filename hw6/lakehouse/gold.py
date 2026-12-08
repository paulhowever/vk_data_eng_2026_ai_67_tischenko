import argparse
import time

from pyiceberg.exceptions import NoSuchTableError
from pyspark.sql import functions as F

from . import common

SKILL_COLUMNS = ["skill1", "skill2", "skill3"]
GOLD_COLUMNS = ["k", *SKILL_COLUMNS, "vacancies", "salary_vacancies", "salary_employers", "median_salary",
                "min_salary_vacancies"]


def exploded(silver):
    return silver.filter(F.size("skills") > 0).select(
        "vacancy_id", "employer_id", "salary_net", F.explode("skills").alias("skill")
    )


def combos(skills, k):
    base = skills.alias("s1").select(
        "s1.vacancy_id", "s1.employer_id", "s1.salary_net", F.col("s1.skill").alias("skill1")
    )
    for i in range(2, k + 1):
        other = skills.alias(f"s{i}").select(
            F.col(f"s{i}.vacancy_id").alias("vid"), F.col(f"s{i}.skill").alias(f"skill{i}")
        )
        base = base.join(
            other, (F.col("vacancy_id") == F.col("vid")) & (F.col(f"skill{i - 1}") < F.col(f"skill{i}"))
        ).drop("vid")
    return base


def stacks(silver, min_n):
    skills = exploded(silver).cache()
    parts = []
    for k in (1, 2, 3):
        keys = SKILL_COLUMNS[:k]
        grouped = combos(skills, k).groupBy(*keys).agg(
            F.count("*").alias("vacancies"),
            F.count("salary_net").alias("salary_vacancies"),
            F.countDistinct(F.when(F.col("salary_net").isNotNull(), F.col("employer_id"))).alias("salary_employers"),
            F.percentile("salary_net", 0.5).alias("median_raw"),
        )
        for missing in SKILL_COLUMNS[k:]:
            grouped = grouped.withColumn(missing, F.lit(None).cast("string"))
        parts.append(grouped.withColumn("k", F.lit(k)))
    result = parts[0].unionByName(parts[1]).unionByName(parts[2])
    return result.select(
        F.col("k").cast("int"),
        *SKILL_COLUMNS,
        F.col("vacancies").cast("long"),
        F.col("salary_vacancies").cast("long"),
        F.col("salary_employers").cast("long"),
        F.when(F.col("salary_vacancies") >= min_n, F.col("median_raw")).alias("median_salary"),
        F.lit(min_n).cast("int").alias("min_salary_vacancies"),
    ).orderBy("k", F.desc("vacancies"), *SKILL_COLUMNS)


def write_gold(cat, arrow):
    try:
        table = cat.load_table(common.GOLD)
        table.overwrite(arrow)
    except NoSuchTableError:
        table = cat.create_table(common.GOLD, schema=arrow.schema)
        table.append(arrow)
    return cat.load_table(common.GOLD)


def tag_current(table, tag):
    if tag in table.refs():
        table.manage_snapshots().remove_tag(tag).commit()
    table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, tag).commit()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="python -m lakehouse.gold")
    parser.add_argument("--min-n", type=int, default=30)
    parser.add_argument("--tag")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    started = time.perf_counter()
    cat = common.catalog()
    spark = common.spark("hw6-gold")
    silver = common.read_table(spark, cat.load_table(common.SILVER),
                               columns=("vacancy_id", "employer_id", "salary_net", "skills"))
    print(f"silver rows in Spark: {silver.count():,}; median rule: salary in >= {args.min_n} vacancies")

    gold = stacks(silver, args.min_n).cache()
    common.title("gold summary by stack size")
    gold.groupBy("k").agg(
        F.count("*").alias("stacks"),
        F.sum("vacancies").alias("sum_vacancies"),
        F.count("median_salary").alias("with_median"),
    ).orderBy("k").show()
    for k in (1, 2, 3):
        gold.filter(F.col("k") == k).show(5, truncate=False)

    table = write_gold(cat, gold.toArrow())
    if args.tag:
        tag_current(table, args.tag)
        table = cat.load_table(common.GOLD)
    snapshot = table.current_snapshot()
    common.title(f"{common.GOLD} written")
    print(f"snapshot_id {snapshot.snapshot_id}, operation {snapshot.summary.operation.value}, "
          f"total-records {snapshot.summary['total-records']}, refs {sorted(table.refs())}")
    print(f"\ntotal {time.perf_counter() - started:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
