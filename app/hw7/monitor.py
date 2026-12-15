import csv
import os
import time

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient

from hw7.common import (BOOTSTRAP, GROUP_DECISION, GROUP_SINK, METRICS_CSV, TOPIC_ANSWERS, TOPIC_VACANCIES, now_iso,
                        say)

PERIOD = float(os.environ.get("MONITOR_PERIOD", "2"))
FIELDS = ["time", "vacancies_end", "decision_offset", "decision_lag", "answers_end", "sink_offset", "rows_in_iceberg",
          "end_to_end_lag"]
SINK_ROWS = METRICS_CSV.parent / "sink_rows.txt"


_probes = {}


def committed(admin, group, topic):
    c = _probes.get(group)
    if c is None:
        c = _probes[group] = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False})
    off = c.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
    return max(off, 0)


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    probe = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "hw7-monitor", "enable.auto.commit": False})
    METRICS_CSV.parent.mkdir(exist_ok=True)
    new = not METRICS_CSV.exists()
    with open(METRICS_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new or METRICS_CSV.stat().st_size == 0:
            w.writeheader()
            f.flush()
        say(f"monitor: каждые {PERIOD} с пишу offset и лаг групп {GROUP_DECISION}, {GROUP_SINK} в logs/metrics.csv")
        while True:
            try:
                v_end = probe.get_watermark_offsets(TopicPartition(TOPIC_VACANCIES, 0), timeout=10)[1]
                a_end = probe.get_watermark_offsets(TopicPartition(TOPIC_ANSWERS, 0), timeout=10)[1]
                d_off = committed(admin, GROUP_DECISION, TOPIC_VACANCIES)
                s_off = committed(admin, GROUP_SINK, TOPIC_ANSWERS)
            except Exception as e:
                say(f"monitor: {e}")
                time.sleep(PERIOD)
                continue
            try:
                rows = int(SINK_ROWS.read_text(encoding="utf-8").strip() or 0)
            except (OSError, ValueError):
                rows = 0
            w.writerow(dict(time=now_iso(), vacancies_end=v_end, decision_offset=d_off, decision_lag=v_end - d_off,
                            answers_end=a_end, sink_offset=s_off, rows_in_iceberg=rows,
                            end_to_end_lag=max(v_end - rows, 0)))
            f.flush()
            time.sleep(PERIOD)


if __name__ == "__main__":
    main()
