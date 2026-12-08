import json

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.expressions import In

from . import config

SIZE = 150


def main():
    cat = config.catalog()
    silver = cat.load_table(config.SILVER).scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow()
    print(f"silver {config.SILVER}: {silver.num_rows:,} vacancies of the PHP segment")
    ids = [str(v) for v in silver["vacancy_id"].to_pylist()]
    texts = cat.load_table(config.BRONZE).scan(
        row_filter=In("vacancy_id", ids), selected_fields=("vacancy_id", "description")
    ).to_arrow()
    texts = texts.set_column(0, "vacancy_id", pc.cast(texts["vacancy_id"], pa.int64()))
    print(f"descriptions joined from {config.BRONZE} by vacancy_id: {texts.num_rows:,}")

    rows = silver.join(texts, "vacancy_id").sort_by([("published_at", "descending"), ("vacancy_id", "descending")])
    seen = set()
    batch = []
    duplicates = 0
    for row in rows.to_pylist():
        if row["description"] in seen:
            duplicates += 1
            continue
        seen.add(row["description"])
        batch.append(row)
    print(f"ordered by published_at desc, vacancy_id desc; dropped {duplicates:,} vacancies with an already seen "
          f"description; unique descriptions {len(batch):,}")
    batch = batch[:SIZE]

    config.BATCH_FILE.parent.mkdir(parents=True, exist_ok=True)
    with config.BATCH_FILE.open("w", encoding="utf-8") as handle:
        for row in batch:
            handle.write(json.dumps({
                "vacancy_id": row["vacancy_id"],
                "name": row["name"],
                "description": row["description"],
                "published_at": row["published_at"].isoformat(),
            }, ensure_ascii=False) + "\n")
    lengths = sorted(len(row["description"]) for row in batch)
    print(f"wrote {len(batch)} vacancies to {config.BATCH_FILE.relative_to(config.REPO)}")
    print(f"published_at from {batch[0]['published_at']} down to {batch[-1]['published_at']}; "
          f"vacancy_id first {batch[0]['vacancy_id']}, last {batch[-1]['vacancy_id']}")
    print(f"description length: min {lengths[0]:,}, median {lengths[len(lengths) // 2]:,}, max {lengths[-1]:,} chars")
    for row in batch[:5]:
        print(f"  {row['published_at']}  {row['vacancy_id']}  {row['name']}")


if __name__ == "__main__":
    main()
