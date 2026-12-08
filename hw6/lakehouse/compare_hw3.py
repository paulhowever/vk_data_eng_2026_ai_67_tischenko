from pyspark.sql import functions as F

from . import common

SKILLS = ["skill1", "skill2", "skill3"]
TOP = 10
HW3_MEDIANS = {
    1: ("salary/singles.csv", {"skill": "skill1", "med": "hw3_median", "n": "hw3_n"}),
    2: ("salary/pairs.csv", {"med_pair": "hw3_median", "n": "hw3_n", "emp": "hw3_emp"}),
    3: ("salary/triples.csv", {"med_triple": "hw3_median", "n": "hw3_n", "emp": "hw3_emp"}),
}


def read_csv(spark, relative):
    return spark.read.csv(str(common.HW3_RESULTS / relative), header=True, inferSchema=True)


def hw3_counts(spark, k):
    df = read_csv(spark, f"mapreduce/k{k}.csv")
    return df.select(*[F.col(c).cast("string") for c in SKILLS[:k]], F.col("count").cast("long").alias("hw3_count"))


def hw3_medians(spark, k):
    relative, renames = HW3_MEDIANS[k]
    df = read_csv(spark, relative)
    for old, new in renames.items():
        df = df.withColumnRenamed(old, new)
    columns = [*SKILLS[:k], "hw3_n", "hw3_median", *(["hw3_emp"] if k > 1 else [])]
    df = df.select(*columns)
    if k == 1:
        df = df.filter(F.col("hw3_n") > 0)
    return df


def gold_k(gold, k):
    return gold.filter(F.col("k") == k).select(*SKILLS[:k], "vacancies", "salary_vacancies", "salary_employers",
                                               "median_salary")


def full_counts(gold, spark, k):
    keys = SKILLS[:k]
    joined = gold_k(gold, k).join(hw3_counts(spark, k), keys, "full_outer")
    only_gold = joined.filter(F.col("hw3_count").isNull()).count()
    only_hw3 = joined.filter(F.col("vacancies").isNull()).count()
    different = joined.filter(F.col("vacancies") != F.col("hw3_count")).count()
    print(f"  k={k}: gold {gold_k(gold, k).count():>7,} keys, ДЗ3 MapReduce {hw3_counts(spark, k).count():>7,} keys; "
          f"only in gold {only_gold}, only in ДЗ3 {only_hw3}, different counts {different}")


def full_medians(gold, spark, k):
    keys = SKILLS[:k]
    joined = gold_k(gold, k).join(hw3_medians(spark, k), keys, "inner")
    both = joined.filter(F.col("median_salary").isNotNull())
    different = both.filter(F.col("median_salary") != F.col("hw3_median")).count()
    gold_with = gold_k(gold, k).filter(F.col("median_salary").isNotNull()).count()
    hw3_with = hw3_medians(spark, k).filter(F.col("hw3_n") >= 30).count()
    print(f"  k={k}: medians in gold {gold_with:>5,}, in ДЗ3 with n >= 30 {hw3_with:>5,}, "
          f"compared {both.count():>5,}, different {different}")
    return joined


def top_by_count(gold, spark, k):
    keys = SKILLS[:k]
    top = gold_k(gold, k).orderBy(F.desc("vacancies"), *keys).limit(TOP)
    joined = top.join(hw3_counts(spark, k), keys, "left").join(
        hw3_medians(spark, k).select(*keys, "hw3_median"), keys, "left")
    return joined.select(
        *keys, "vacancies", "hw3_count", (F.col("vacancies") - F.col("hw3_count")).alias("diff_count"),
        "salary_vacancies", "median_salary", "hw3_median",
    ).orderBy(F.desc("vacancies"), *keys)


def top_by_median(gold, spark, k):
    keys = SKILLS[:k]
    top = gold_k(gold, k).filter(F.col("median_salary").isNotNull()).orderBy(
        F.desc("median_salary"), F.desc("salary_vacancies"), *keys).limit(TOP)
    hw3 = hw3_medians(spark, k)
    joined = top.join(hw3, keys, "left")
    note = F.when(F.col("hw3_median").isNull() & (F.col("salary_employers") < 10),
                  F.lit("нет в ДЗ3: работодателей < 10"))
    if k == 1:
        note = F.lit(None).cast("string")
    return joined.select(
        *keys, "salary_vacancies", "salary_employers", "median_salary", "hw3_median",
        (F.col("median_salary") - F.col("hw3_median")).alias("diff_median"), note.alias("note"),
    ).orderBy(F.desc("median_salary"), F.desc("salary_vacancies"), *keys)


def main():
    cat = common.catalog()
    spark = common.spark("hw6-compare-hw3")
    table = cat.load_table(common.GOLD)
    tagged = table.snapshot_by_name(common.HW3_TAG)
    print(f"gold read by tag '{common.HW3_TAG}': snapshot_id {tagged.snapshot_id}")
    gold = common.read_table(spark, table, snapshot_id=tagged.snapshot_id).cache()

    common.title("all stacks: vacancies per stack vs ДЗ3 MapReduce results/mapreduce/k{1,2,3}.csv")
    for k in (1, 2, 3):
        full_counts(gold, spark, k)
    common.title("all stacks: median salary vs ДЗ3 results/salary/{singles,pairs,triples}.csv")
    for k in (1, 2, 3):
        full_medians(gold, spark, k)

    for k, name in ((1, "skills"), (2, "pairs"), (3, "triples")):
        common.title(f"top-{TOP} {name} by number of vacancies, gold@{common.HW3_TAG} vs ДЗ3")
        top_by_count(gold, spark, k).show(truncate=False)
        common.title(f"top-{TOP} {name} by median salary (salary in >= 30 vacancies), gold@{common.HW3_TAG} vs ДЗ3")
        top_by_median(gold, spark, k).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
