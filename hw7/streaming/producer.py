import argparse
import json
import time

from confluent_kafka import Producer

from . import config, messages


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="python -m streaming.producer")
    parser.add_argument("--pause", type=float, default=0.2)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    batch = [json.loads(line) for line in config.BATCH_FILE.read_text(encoding="utf-8").splitlines()]
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    delivered = []

    def on_delivery(error, message):
        if error:
            raise SystemExit(f"delivery failed: {error}")
        delivered.append(message.offset())

    config.log(f"producer: {len(batch)} vacancies from {config.BATCH_FILE.name} -> topic {config.TOPIC_VACANCIES}")
    started = time.perf_counter()
    for row in batch:
        message = {
            "vacancy_id": row["vacancy_id"],
            "name": row["name"],
            "description": row["description"],
            "published_at": row["published_at"],
            "sent_at": config.now_iso(),
        }
        producer.produce(config.TOPIC_VACANCIES, key=str(row["vacancy_id"]), value=messages.encode("vacancy", message),
                         on_delivery=on_delivery)
        producer.flush()
        config.log(f"sent vacancy_id={row['vacancy_id']} offset={delivered[-1]}")
        time.sleep(args.pause)
    config.log(f"producer done: {len(delivered)} messages, offsets {min(delivered)}..{max(delivered)}, "
               f"{time.perf_counter() - started:.1f} s")


if __name__ == "__main__":
    main()
