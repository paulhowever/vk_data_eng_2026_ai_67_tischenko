# ДЗ 7 — потоковая обработка вакансий PHP: Kafka → decision model → Iceberg

Producer → topic `vacancies` → decision service (group `decision-service`, Ollama `qwen2.5:3b`) → topic `answers`
→ sink (group `iceberg-sink`) → Iceberg `stream.vacancy_answers` в каталоге ДЗ 6 (`../hw6/catalog/catalog.db`,
warehouse `s3://hh-iceberg/warehouse` в RustFS).

Отчёт: [report/report.pdf](report/report.pdf), журналы: [logs](logs), ответы модели из Iceberg:
[results/answers.csv](results/answers.csv), схемы сообщений: [schemas](schemas).

```bash
docker compose -f ../docker-compose.yml up -d
docker compose up -d
brew install ollama && brew services start ollama && ollama pull qwen2.5:3b
uv sync
uv run python -m streaming.prepare
uv run python -m streaming.long_texts
./run_pipeline.sh
uv run python -m streaming.metrics
uv run python -m streaming.verify
```

| Файл | Что делает |
|---|---|
| `streaming/prepare.py` | этап 1: 150 вакансий из silver (новые → старые, дедупликация по description) → `data/batch.jsonl` |
| `streaming/long_texts.py` | 20 самых длинных вакансий: формат и грейд по целому тексту и по чанкам |
| `streaming/producer.py` | сервис 1: по одной вакансии в топик `vacancies` |
| `streaming/decision_service.py` | сервис 2: читает `vacancies` в группе `decision-service`, спрашивает модель, пишет в `answers`, коммитит offset после отправки ответа |
| `streaming/sink.py` | сервис 3: читает `answers` пачками, дописывает в Iceberg, пропускает уже записанные vacancy_id, коммитит offset после коммита Iceberg |
| `streaming/monitor.py` | раз в 10 с: LAG обеих групп из `kafka-consumer-groups.sh` и число строк в Iceberg → `logs/lag.csv` |
| `streaming/metrics.py` | скорость по журналам сервиса модели и сводка лага → `logs/09_metrics.txt` |
| `streaming/verify.py` | этап 5: потери, дубли, выгрузка `results/answers.csv` |
| `run_pipeline.sh` | запуск всех сервисов, kill -9 сервиса модели на 75-й вакансии, пауза 120 с, перезапуск |
