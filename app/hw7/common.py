import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jsonschema

MSK = timezone(timedelta(hours=3))
REPO = Path(os.environ.get("HW7_REPO", "/work/repo"))
HW6 = Path(os.environ.get("HW6_DIR_IN", "/work/hw6"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://ollama:11434")
MODEL = os.environ.get("MODEL", "d3:2b")
CHUNK_CHARS = int(os.environ.get("CHUNK_CHARS", "1200"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "150"))

TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"
TX_ID = "decision-service-tx"
SILVER = "silver.vacancies_frontend"
ANSWERS_TABLE = "stream.vacancy_answers"
BATCH_FILE = REPO / "data" / "batch.jsonl"
ANSWERS_CSV = REPO / "answers" / "vacancy_answers.csv"
METRICS_CSV = REPO / "logs" / "metrics.csv"

GRADES = ["junior", "middle", "senior", "lead"]
FORMATS = ["офис", "гибрид", "удалённо", "не указано"]

sys.stdout.reconfigure(line_buffering=True)


def now_iso():
    return datetime.now(MSK).isoformat(timespec="seconds")


def stamp():
    return datetime.now(MSK).strftime("%H:%M:%S")


def say(*args):
    print(f"[{stamp()}]", *args, flush=True)


def load_schema(name):
    return json.loads((REPO / "schemas" / f"{name}.schema.json").read_text(encoding="utf-8"))


class Validator:
    def __init__(self, name):
        self.v = jsonschema.Draft202012Validator(load_schema(name), format_checker=jsonschema.FormatChecker())

    def check(self, obj):
        errors = sorted(self.v.iter_errors(obj), key=lambda e: e.path)
        if errors:
            raise ValueError("; ".join(e.message for e in errors))
        return obj


def catalog():
    from pyiceberg.catalog.sql import SqlCatalog
    os.chdir(HW6)
    return SqlCatalog("lakehouse", uri="sqlite:///warehouse/catalog.db", warehouse="warehouse")


def read_batch():
    with open(BATCH_FILE, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]
