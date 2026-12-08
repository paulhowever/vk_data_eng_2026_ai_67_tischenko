import signal
import time

from confluent_kafka import Consumer, KafkaError, Producer

from . import config, messages, model


def main():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP,
        "group.id": config.GROUP_DECISION,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 600000,
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    consumer.subscribe([config.TOPIC_VACANCIES])
    running = {"value": True}
    signal.signal(signal.SIGTERM, lambda *_: running.update(value=False))
    config.log(f"decision service: group {config.GROUP_DECISION}, topic {config.TOPIC_VACANCIES} -> "
               f"{config.TOPIC_ANSWERS}, model {config.MODEL}, chunk {config.CHUNK_CHARS} chars")
    first = True
    processed = 0
    started = time.perf_counter()
    while running["value"]:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                config.log(f"kafka error: {message.error()}")
            continue
        if first:
            committed = consumer.committed(consumer.assignment())
            config.log(f"assigned {[(p.topic, p.partition) for p in consumer.assignment()]}, committed offset "
                       f"{[p.offset for p in committed]}, first message offset {message.offset()}")
            first = False
        vacancy = messages.decode("vacancy", message.value())
        decision = model.decide(vacancy["name"], vacancy["description"])
        answer = {
            "vacancy_id": vacancy["vacancy_id"],
            "grade": decision["grade"],
            "work_format": decision["work_format"],
            "model": config.MODEL,
            "answered_at": config.now_iso(),
            "chunks": decision["chunks"],
            "latency_ms": decision["latency_ms"],
            "source_offset": message.offset(),
        }
        producer.produce(config.TOPIC_ANSWERS, key=str(answer["vacancy_id"]), value=messages.encode("answer", answer))
        producer.flush()
        consumer.commit(message=message, asynchronous=False)
        processed += 1
        rate = processed / (time.perf_counter() - started) * 60
        config.log(f"offset={message.offset()} vacancy_id={answer['vacancy_id']} grade={answer['grade']} "
                   f"work_format={answer['work_format']} chunks={answer['chunks']} {answer['latency_ms']} ms "
                   f"processed={processed} rate={rate:.1f}/min")
    consumer.close()
    config.log(f"decision service stopped after {processed} vacancies")


if __name__ == "__main__":
    main()
