import argparse
import json
import os
import signal
import sys
import time

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException, TopicPartition
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType

from hw7.common import ANSWERS_TABLE, BOOTSTRAP, GROUP_SINK, REPO, TOPIC_ANSWERS, Validator, catalog, say

SINK_ROWS = REPO / "logs" / "sink_rows.txt"

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
    NestedField(6, "grade_confidence", DoubleType(), required=True),
    NestedField(7, "work_format_confidence", DoubleType(), required=True),
    NestedField(8, "chunks", IntegerType(), required=True),
    NestedField(9, "inference_ms", LongType(), required=True),
)
FLUSH_ROWS = int(os.environ.get("SINK_FLUSH_ROWS", "10"))
FLUSH_SECONDS = float(os.environ.get("SINK_FLUSH_SECONDS", "5"))


def init_table():
    cat = catalog()
    try:
        cat.create_namespace("stream")
    except NamespaceAlreadyExistsError:
        pass
    try:
        cat.purge_table(ANSWERS_TABLE)
        say(f"прежняя таблица {ANSWERS_TABLE} удалена")
    except NoSuchTableError:
        pass
    t = cat.create_table(ANSWERS_TABLE, schema=SCHEMA, properties={"write.parquet.compression-codec": "zstd"})
    say(f"создана таблица {ANSWERS_TABLE} в каталоге ДЗ 6 (warehouse/catalog.db), location {t.location()}")
    print(t.schema())


def run():
    validator = Validator("answer")
    table = catalog().load_table(ANSWERS_TABLE)
    existing = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    say(f"sink: таблица {ANSWERS_TABLE}, уже записано {len(existing)} ответов, группа {GROUP_SINK}")
    SINK_ROWS.write_text(str(len(existing)), encoding="utf-8")
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP_SINK, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
    consumer.subscribe([TOPIC_ANSWERS])
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    buf, last, started = [], None, None
    while True:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                raise KafkaException(msg.error())
            buf.append(validator.check(json.loads(msg.value())))
            last = msg
            started = started or time.monotonic()
        if buf and (len(buf) >= FLUSH_ROWS or time.monotonic() - started >= FLUSH_SECONDS):
            fresh, skipped = [], 0
            for a in buf:
                if a["vacancy_id"] in existing:
                    skipped += 1
                    continue
                existing.add(a["vacancy_id"])
                fresh.append(a)
            next_offset = last.offset() + 1
            if fresh:
                table.append(pa.Table.from_pylist(fresh, schema=SCHEMA.as_arrow()),
                             snapshot_properties={"kafka.topic": TOPIC_ANSWERS, "kafka.next_offset": str(next_offset)})
            consumer.commit(offsets=[TopicPartition(last.topic(), last.partition(), next_offset)], asynchronous=False)
            snap = table.current_snapshot()
            SINK_ROWS.write_text(str(len(existing)), encoding="utf-8")
            say(f"записано {len(fresh)} ответов (повторов пропущено {skipped}), offset до {last.offset()}, "
                f"всего в таблице {snap.summary['total-records'] if snap else 0}, snapshot {snap.snapshot_id if snap else '-'}")
            buf, started = [], None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--init", action="store_true")
    a = ap.parse_args()
    init_table() if a.init else run()


if __name__ == "__main__":
    main()
