import argparse
import os
from pathlib import Path

from run_all import DECISION, ROOT, Compose, finish, note, record_restart, running, start_snapshots


def main():
    ap = argparse.ArgumentParser(description="завершение потока, если run_all.py оборвался после перезапуска сервиса модели")
    ap.add_argument("--hw6", default=os.environ.get("HW6_DIR", str(ROOT.parent / "vk-de-hw6-iceberg-spark-frontend")))
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    compose = Compose({"HW6_DIR": str(Path(a.hw6).resolve())})
    if not running(DECISION):
        raise SystemExit("сервис модели не запущен: продолжать нечего")
    fl = "05_failover.txt"
    note(fl, "run_all.py остановился на ожидании строки о перезапуске (ошибка в шаблоне поиска по журналу сервиса); "
             "сервис уже перезапущен, дальше прогон ведёт finish_run.py")
    record_restart(fl)
    stop = start_snapshots()
    finish(compose, a, "04_stream.txt", None, stop)


if __name__ == "__main__":
    main()
