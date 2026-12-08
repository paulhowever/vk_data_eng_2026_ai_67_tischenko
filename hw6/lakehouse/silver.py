import time
from dataclasses import dataclass

from pyiceberg.transforms import MonthTransform
from pyspark.sql import Window
from pyspark.sql import functions as F

from . import common

BRONZE_COLUMNS = [
    "source", "vacancy_id", "status", "snapshot_date", "published_at", "area", "employer_id",
    "employer_inn", "employer_ogrn", "employer_name", "name", "role", "sphere", "salary_from",
    "salary_to", "currency", "gross", "experience", "schedule", "employment", "key_skills", "url",
]
TEXT_COLUMNS = [
    "source", "status", "area", "employer_name", "name", "role", "sphere", "currency",
    "experience", "schedule", "employment", "key_skills", "url",
]


@dataclass
class Check:
    name: str
    action: str
    violations: int = 0


def blank_to_null(column):
    return F.when(F.trim(F.col(column)) == "", F.lit(None)).otherwise(F.col(column))


def normalized_skills(column):
    tokens = F.split(F.coalesce(F.col(column), F.lit("")), ";")
    cleaned = F.transform(tokens, lambda token: F.lower(F.regexp_replace(token, r"(?U)^\s+|\s+$", "")))
    return F.array_sort(F.array_distinct(F.filter(cleaned, lambda token: token != "")))


def python_skills(raw):
    if not raw:
        return []
    return sorted({token.strip().lower() for token in raw.split(";") if token.strip()})


def select_variant(bronze):
    return bronze.filter((F.col("role") == common.ROLE) & F.lower(F.col("name")).contains(common.KEYWORD))


def cast_types(df):
    text = {column: blank_to_null(column) for column in TEXT_COLUMNS}
    return df.select(
        text["source"].alias("source"),
        blank_to_null("vacancy_id").try_cast("long").alias("vacancy_id"),
        text["status"].alias("status"),
        F.try_to_timestamp(blank_to_null("snapshot_date"), F.lit("yyyy-MM-dd")).cast("date").alias("snapshot_date"),
        F.try_to_timestamp(blank_to_null("published_at"), F.lit("yyyy-MM-dd")).cast("date").alias("published_at"),
        text["area"].alias("area"),
        blank_to_null("employer_id").try_cast("long").alias("employer_id"),
        blank_to_null("employer_inn").try_cast("long").alias("employer_inn"),
        blank_to_null("employer_ogrn").try_cast("long").alias("employer_ogrn"),
        text["employer_name"].alias("employer_name"),
        text["name"].alias("name"),
        text["role"].alias("role"),
        text["sphere"].alias("sphere"),
        blank_to_null("salary_from").try_cast("double").alias("salary_from"),
        blank_to_null("salary_to").try_cast("double").alias("salary_to"),
        text["currency"].alias("currency"),
        F.when(F.col("gross") == "true", F.lit(True)).when(F.col("gross") == "false", F.lit(False)).alias("gross"),
        text["experience"].alias("experience"),
        text["schedule"].alias("schedule"),
        text["employment"].alias("employment"),
        text["key_skills"].alias("key_skills_raw"),
        normalized_skills("key_skills").alias("skills"),
        text["url"].alias("url"),
    )


def add_net_salary(df):
    low, high = F.col("salary_from"), F.col("salary_to")
    mid = F.coalesce((low + high) / 2, low, high)
    factor = F.when(F.col("gross"), F.lit(common.NET_FACTOR)).otherwise(F.lit(1.0))
    return df.withColumn("salary_net", F.when(F.col("currency") == "RUR", mid * factor))


def run_checks(df, export_date):
    checks = []

    # Проверка 1. Обязательные поля: vacancy_id, published_at, name и role не null.
    # Без id вакансию нельзя дедуплицировать и связать с источником, без даты публикации
    # строка не попадёт ни в одну партицию по месяцу, без названия и роли нельзя доказать,
    # что вакансия относится к варианту. Ловит битые строки CSV и неудачные приведения
    # типов: try_cast возвращает null вместо падения джоба. Такие строки удаляются.
    required = Check("required_fields", "drop row")
    bad = F.col("vacancy_id").isNull() | F.col("published_at").isNull() | F.col("name").isNull() | F.col("role").isNull()
    required.violations = df.filter(bad).count()
    df = df.filter(~bad)
    checks.append(required)

    # Проверка 2. Уникальность vacancy_id.
    # Одна вакансия должна учитываться один раз, иначе её зарплата получит двойной вес
    # в медиане, а число вакансий у стека завысится. Ловит повторную выгрузку одной и той же
    # вакансии из разных снимков; оставляем самую свежую строку по snapshot_date.
    unique = Check("unique_vacancy_id", "keep latest snapshot")
    window = Window.partitionBy("vacancy_id").orderBy(F.col("snapshot_date").desc_nulls_last())
    ranked = df.withColumn("_rank", F.row_number().over(window))
    unique.violations = ranked.filter(F.col("_rank") > 1).count()
    df = ranked.filter(F.col("_rank") == 1).drop("_rank")
    checks.append(unique)

    # Проверка 3. Дата публикации не из будущего.
    # published_at не может быть позже даты выгрузки датасета (максимальный snapshot_date
    # по всему bronze) и сегодняшней даты. Ловит перепутанный формат даты (день/месяц)
    # и мусорные значения, которые создали бы партиции из будущего. Со snapshot_date своей
    # строки сравнивать нельзя: у 22 644 вакансий bronze published_at позже снимка, потому что
    # hh.ru обновляет дату публикации при переподнятии вакансии. Такие строки удаляются.
    future = Check("published_not_in_future", "drop row")
    bad = (F.col("published_at") > F.current_date()) | (F.col("published_at") > F.lit(export_date))
    future.violations = df.filter(bad).count()
    df = df.filter(~bad)
    checks.append(future)

    # Проверка 4. Нижняя граница вилки не больше верхней.
    # Ловит перепутанные поля salary_from/salary_to и опечатки в одной из границ: середина
    # такой вилки бессмысленна. Зарплата обнуляется, а вакансия остаётся в счётчиках навыков.
    order = Check("salary_from_le_salary_to", "salary_net = null")
    bad = F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull() & (F.col("salary_from") > F.col("salary_to"))
    order.violations = df.filter(bad & F.col("salary_net").isNotNull()).count()
    df = df.withColumn("salary_net", F.when(bad, F.lit(None)).otherwise(F.col("salary_net")))
    checks.append(order)

    # Проверка 5. Зарплата указана в рублях.
    # Медиана считается в рублях на руки, а вилку в USD/EUR/KZT без курса пересчитать нельзя.
    # Ловит зарплаты в другой валюте и вилки без валюты, которые иначе попали бы в медиану
    # как рубли. salary_net для них уже null (add_net_salary берёт только RUR), здесь их считаем.
    currency = Check("salary_currency_rur", "salary_net = null")
    currency.violations = df.filter(
        (F.col("salary_from").isNotNull() | F.col("salary_to").isNotNull())
        & (F.col("currency").isNull() | (F.col("currency") != "RUR"))
    ).count()
    checks.append(currency)

    # Проверка 6. Зарплата на руки в пределах 20 000..1 000 000 руб. (те же границы, что в ДЗ 3).
    # Ловит почасовые и годовые ставки, лишний или потерянный ноль и заглушки вроде 1 руб.,
    # которые сдвигают медиану. Зарплата обнуляется, вакансия остаётся в счётчиках навыков.
    salary_range = Check("salary_net_in_range", "salary_net = null")
    bad = F.col("salary_net").isNotNull() & ~F.col("salary_net").between(common.MIN_SALARY, common.MAX_SALARY)
    salary_range.violations = df.filter(bad).count()
    df = df.withColumn("salary_net", F.when(bad, F.lit(None)).otherwise(F.col("salary_net")))
    checks.append(salary_range)

    # Проверка 7. Корректность преобразования навыков.
    # Массив skills из Spark должен совпасть с эталонной нормализацией ДЗ 3 (split по ';',
    # strip, lower, без пустых, без повторов, по алфавиту) для каждой строки варианта.
    # Ловит расхождения trim/lower/array_sort в Spark и Python и потерю навыков при разборе:
    # из-за них стеки и медианы разошлись бы с ДЗ 3. При любом расхождении джоб останавливается.
    skills = Check("skills_normalized", "fail job")
    pairs = df.select("key_skills_raw", "skills").collect()
    skills.violations = sum(python_skills(row.key_skills_raw) != row.skills for row in pairs)
    checks.append(skills)
    if skills.violations:
        raise SystemExit(f"skills normalization differs from HW3 in {skills.violations} rows")

    return df, checks


def print_checks(checks):
    common.title("data quality checks")
    width = max(len(check.name) for check in checks)
    for check in checks:
        print(f"  {check.name:<{width}}  violations {check.violations:>5,}  action: {check.action}")


def write_silver(cat, df):
    arrow = df.orderBy("published_at", "vacancy_id").toArrow()
    table = common.recreate(cat, common.SILVER, arrow.schema)
    with table.update_spec() as spec:
        spec.add_field("published_at", MonthTransform(), "published_month")
    table.append(arrow)
    return cat.load_table(common.SILVER)


def main():
    started = time.perf_counter()
    cat = common.catalog()
    spark = common.spark("hw6-silver")
    bronze = common.read_table(spark, cat.load_table(common.BRONZE), columns=BRONZE_COLUMNS)
    print(f"bronze rows in Spark: {bronze.count():,}")

    variant = select_variant(bronze)
    print(f"variant: role = '{common.ROLE}' and lower(name) contains '{common.KEYWORD}': {variant.count():,} rows")
    typed = add_net_salary(cast_types(variant)).cache()
    export_date = bronze.select(F.max(F.to_date("snapshot_date"))).first()[0]
    print(f"dataset export date (max snapshot_date in bronze): {export_date}")
    clean, checks = run_checks(typed, export_date)
    clean = clean.cache()
    print_checks(checks)

    common.title("silver summary")
    clean.select(
        F.count("*").alias("vacancies"),
        F.count(F.when(F.size("skills") > 0, 1)).alias("with_skills"),
        F.count("salary_net").alias("with_salary"),
        F.count(F.when(F.col("salary_net").isNotNull() & (F.size("skills") > 0), 1)).alias("salary_and_skills"),
        F.percentile("salary_net", 0.5).alias("median_net"),
        F.min("published_at").alias("first_published"),
        F.max("published_at").alias("last_published"),
    ).show(truncate=False)
    clean.select("vacancy_id", "published_at", "name", "salary_from", "salary_to", "currency", "gross",
                 "salary_net", "skills").show(5, truncate=60)
    clean.printSchema()

    table = write_silver(cat, clean)
    common.title(f"{common.SILVER} partition spec")
    print(table.spec())
    common.title(f"{common.SILVER} partitions")
    partitions = table.inspect.partitions().to_pylist()
    for row in sorted(partitions, key=lambda r: r["partition"]["published_month"]):
        month = row["partition"]["published_month"]
        print(f"  published_month={1970 + month // 12}-{month % 12 + 1:02d}  records {row['record_count']:>5,}  "
              f"files {row['file_count']}")
    print(f"  total records {sum(r['record_count'] for r in partitions):,}")
    common.title(f"{common.SILVER} data files")
    for row in table.inspect.files().select(["file_path"]).to_pylist()[:3]:
        print(f"  {row['file_path']}")
    print("  ...")
    print(f"\ntotal {time.perf_counter() - started:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
