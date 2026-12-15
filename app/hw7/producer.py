import json
import os
import time

from confluent_kafka import Producer

from hw7.common import BOOTSTRAP, TOPIC_VACANCIES, Validator, now_iso, read_batch, say

INTERVAL = float(os.environ.get("PRODUCER_INTERVAL", "0.2"))


def main():
    schema = Validator("vacancy")
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all",
                         "client.id": "hw7-producer"})
    batch = read_batch()
    delivered = []

    def on_delivery(err, msg):
        if err is not None:
            raise RuntimeError(f"не доставлено: {err}")
        delivered.append((msg.partition(), msg.offset()))

    say(f"отправляю {len(batch)} вакансий в топик {TOPIC_VACANCIES}, пауза между сообщениями {INTERVAL} с")
    for i, v in enumerate(batch, 1):
        msg = schema.check(dict(vacancy_id=v["vacancy_id"], name=v["name"], description=v["description"],
                                sent_at=now_iso()))
        producer.produce(TOPIC_VACANCIES, key=str(msg["vacancy_id"]).encode(),
                         value=json.dumps(msg, ensure_ascii=False).encode("utf-8"), on_delivery=on_delivery)
        producer.flush(30)
        p, off = delivered[-1]
        if i <= 3 or i % 25 == 0 or i == len(batch):
            say(f"{i:3d}/{len(batch)} vacancy_id={msg['vacancy_id']} -> {TOPIC_VACANCIES}[{p}] offset {off}, sent_at {msg['sent_at']}")
        time.sleep(INTERVAL)
    say(f"готово: доставлено {len(delivered)}, offset {delivered[0][1]}..{delivered[-1][1]}")


if __name__ == "__main__":
    main()
