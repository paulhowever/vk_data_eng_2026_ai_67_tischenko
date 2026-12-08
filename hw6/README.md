# ДЗ 6 — Lakehouse на Apache Iceberg и PySpark (вариант PHP)

Bronze → silver → gold для медианных зарплат стеков навыков PHP-разработчиков из ДЗ 3.
PySpark 4.0.1 считает, PyIceberg 0.12 хранит таблицы, каталог — SQLite (`catalog/catalog.db`),
данные и метаданные таблиц — в RustFS `s3://hh-iceberg/warehouse` (усложнение: S3).

Отчёт: [report/report.pdf](report/report.pdf), выводы всех запусков: [report/logs](report/logs),
архив каталога и таблиц silver/gold: [archive/lakehouse_silver_gold.tar.gz](archive/lakehouse_silver_gold.tar.gz).

```bash
docker compose -f ../docker-compose.yml up -d
uv sync
uv run python -m lakehouse.bronze
uv run python -m lakehouse.silver
uv run python -m lakehouse.gold --min-n 30 --tag hw3
uv run python -m lakehouse.compare_hw3
uv run python -m lakehouse.gold --min-n 10 --tag min10
uv run python -m lakehouse.snapshots
```

| Модуль | Что делает |
|---|---|
| `lakehouse/bronze.py` | CSV → `bronze.it_vacancies`, 229 388 строк, все колонки string |
| `lakehouse/silver.py` | вариант, типы, навыки, зарплата на руки, 7 проверок качества → `silver.php_vacancies`, партиции `month(published_at)` |
| `lakehouse/gold.py` | стеки из 1/2/3 навыков: число вакансий и медиана → `gold.skill_stacks`, тег версии |
| `lakehouse/compare_hw3.py` | сверка версии `hw3` со счётчиками и медианами ДЗ 3, топ-10 |
| `lakehouse/snapshots.py` | история снапшотов, чтение версии по тегу `hw3`, сравнение с текущей |
