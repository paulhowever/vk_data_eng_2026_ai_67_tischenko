import signal

import pyarrow as pa
from confluent_kafka import Consumer, KafkaError
from pyiceberg.exceptions import NoSuchTableError

from . import config, messages

ARROW_SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
    pa.field("chunks", pa.int32()),
    pa.field("latency_ms", pa.int64()),
    pa.field("source_offset", pa.int64()),
])
BATCH = 10
WAIT_SECONDS = 5.0


def answers_table(cat):
    try:
        return cat.load_table(config.ANSWERS_TABLE)
    except NoSuchTableError:
        return cat.create_table(config.ANSWERS_TABLE, schema=ARROW_SCHEMA)


def main():
    cat = config.catalog()
    table = answers_table(cat)
    stored = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP,
        "group.id": config.GROUP_SINK,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([config.TOPIC_ANSWERS])
    running = {"value": True}
    signal.signal(signal.SIGTERM, lambda *_: running.update(value=False))
    config.log(f"sink: group {config.GROUP_SINK}, topic {config.TOPIC_ANSWERS} -> Iceberg {config.ANSWERS_TABLE}, "
               f"rows already in table {len(stored)}")
    while running["value"]:
        batch = consumer.consume(num_messages=BATCH, timeout=WAIT_SECONDS)
        records = [m for m in batch if not m.error() or m.error().code() != KafkaError._PARTITION_EOF]
        if not records:
            continue
        rows = []
        skipped = 0
        for message in records:
            answer = messages.decode("answer", message.value())
            if answer["vacancy_id"] in stored or any(r["vacancy_id"] == answer["vacancy_id"] for r in rows):
                skipped += 1
                continue
            rows.append(answer)
        if rows:
            table.append(pa.Table.from_pylist(rows, schema=ARROW_SCHEMA))
            stored.update(r["vacancy_id"] for r in rows)
        consumer.commit(message=records[-1], asynchronous=False)
        config.log(f"offsets {records[0].offset()}..{records[-1].offset()}: appended {len(rows)}, "
                   f"skipped duplicates {skipped}, table rows {len(stored)}, "
                   f"snapshot {table.current_snapshot().snapshot_id if rows else '-'}")
    consumer.close()
    config.log("sink stopped")


if __name__ == "__main__":
    main()
