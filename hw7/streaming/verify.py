import csv
import json
from collections import Counter

from . import config, sink

COLUMNS = [field.name for field in sink.ARROW_SCHEMA]


def main():
    batch = [json.loads(line)["vacancy_id"] for line in config.BATCH_FILE.read_text(encoding="utf-8").splitlines()]
    cat = config.catalog()
    table = cat.load_table(config.ANSWERS_TABLE)
    rows = table.scan().to_arrow().to_pylist()
    ids = [row["vacancy_id"] for row in rows]
    counts = Counter(ids)
    duplicates = {vacancy_id: n for vacancy_id, n in counts.items() if n > 1}
    missing = sorted(set(batch) - set(ids))
    extra = sorted(set(ids) - set(batch))
    print(f"Iceberg table {config.ANSWERS_TABLE}: {table.metadata_location}")
    print(f"sent by producer: {len(batch)}, rows in Iceberg: {len(rows)}, distinct vacancy_id: {len(counts)}")
    print(f"missing (sent but not in Iceberg): {len(missing)} {missing}")
    print(f"unexpected (in Iceberg but not sent): {len(extra)} {extra}")
    print(f"duplicates by vacancy_id: {len(duplicates)} {duplicates}")
    offsets = sorted(row["source_offset"] for row in rows)
    print(f"source offsets: {offsets[0]}..{offsets[-1]}, contiguous: {offsets == list(range(offsets[0], offsets[0] + len(offsets)))}")
    print(f"grade: {dict(Counter(row['grade'] for row in rows).most_common())}")
    print(f"work_format: {dict(Counter(row['work_format'] for row in rows).most_common())}")
    print(f"model: {dict(Counter(row['model'] for row in rows))}")
    print(f"chunks per vacancy: {dict(sorted(Counter(row['chunks'] for row in rows).items()))}")
    latency = sorted(row["latency_ms"] for row in rows)
    print(f"model latency per vacancy: mean {sum(latency) / len(latency) / 1000:.2f} s, "
          f"median {latency[len(latency) // 2] / 1000:.2f} s, max {latency[-1] / 1000:.2f} s")
    print("\nsnapshots of the answers table (one per sink micro-batch):")
    for snapshot in table.inspect.snapshots().to_pylist():
        summary = dict(snapshot["summary"])
        print(f"  {snapshot['committed_at']}  {snapshot['snapshot_id']}  added-records {summary.get('added-records')}  "
              f"total-records {summary.get('total-records')}")

    out = config.RESULTS / "answers.csv"
    ordered = sorted(rows, key=lambda row: row["source_offset"])
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows({column: row[column] for column in COLUMNS} for row in ordered)
    print(f"\nexported {len(ordered)} rows to {out.relative_to(config.REPO)}, columns {COLUMNS}")
    if missing or extra or duplicates:
        raise SystemExit("integrity check failed")


if __name__ == "__main__":
    main()
