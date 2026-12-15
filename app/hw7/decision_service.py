import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from hw7.common import (BOOTSTRAP, CHUNK_CHARS, GROUP_DECISION, MODEL, TOPIC_ANSWERS, TOPIC_VACANCIES, TX_ID,
                        Validator, now_iso, say)
from hw7.model_client import decide, ollama_version, warm_up


def main():
    vacancy_schema, answer_schema = Validator("vacancy"), Validator("answer")
    say(f"decision-service: модель {MODEL} (Ollama {ollama_version()}), нарезка описания: "
        f"{'по ' + str(CHUNK_CHARS) + ' символов' if CHUNK_CHARS else 'нет, текст целиком'}, группа {GROUP_DECISION}")
    say(f"загрузка модели: {warm_up(MODEL):.1f} с")
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP_DECISION, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "isolation.level": "read_committed",
                         "max.poll.interval.ms": 900000, "session.timeout.ms": 45000})
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "transactional.id": TX_ID, "enable.idempotence": True,
                         "acks": "all", "transaction.timeout.ms": 900000})
    producer.init_transactions(60)
    say(f"транзакционный producer {TX_ID} готов, незавершённые транзакции прежнего экземпляра отменены")

    def on_assign(c, partitions):
        committed = c.committed(partitions, timeout=30)
        for tp in committed:
            where = "начало топика (offset группы не сохранён)" if tp.offset < 0 else f"offset {tp.offset}"
            say(f"назначена партиция {tp.topic}[{tp.partition}], сохранённая позиция группы: {where}")

    consumer.subscribe([TOPIC_VACANCIES], on_assign=on_assign)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    first = True
    done = 0
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        v = vacancy_schema.check(json.loads(msg.value()))
        if first:
            say(f"первое прочитанное сообщение: offset {msg.offset()}, vacancy_id {v['vacancy_id']}")
            first = False
        res = decide(MODEL, v["name"], v["description"], CHUNK_CHARS)
        answer = answer_schema.check(dict(vacancy_id=v["vacancy_id"], grade=res["grade"], work_format=res["work_format"],
                                          model=MODEL, answered_at=now_iso(), grade_confidence=res["grade_confidence"],
                                          work_format_confidence=res["work_format_confidence"], chunks=res["chunks"],
                                          inference_ms=res["inference_ms"]))
        producer.begin_transaction()
        producer.produce(TOPIC_ANSWERS, key=str(answer["vacancy_id"]).encode(),
                         value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
        producer.send_offsets_to_transaction([TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)],
                                             consumer.consumer_group_metadata(), 60)
        producer.commit_transaction(60)
        done += 1
        say(f"offset {msg.offset():3d} vacancy_id={answer['vacancy_id']} grade={answer['grade']} "
            f"({answer['grade_confidence']:.2f}) format={answer['work_format']} ({answer['work_format_confidence']:.2f}) "
            f"chunks={answer['chunks']} {answer['inference_ms']} мс; части: {res['per_chunk']}; "
            f"зафиксировано: offset группы = {msg.offset() + 1}")


if __name__ == "__main__":
    main()
