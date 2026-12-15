import argparse
import csv
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
RESULTS = ROOT / "results"
MSK = timezone(timedelta(hours=3))
KAFKA = "hw7-kafka"
OLLAMA = "hw7-ollama"
DECISION = "hw7-decision"
GROUPS_SH = "/opt/kafka/bin/kafka-consumer-groups.sh"
TOPICS_SH = "/opt/kafka/bin/kafka-topics.sh"
BOOT = "kafka:9092"

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
except Exception:
    pass


def ts():
    return datetime.now(MSK).strftime("%H:%M:%S")


def write(log, text):
    LOGS.mkdir(exist_ok=True)
    with open(LOGS / log, "a", encoding="utf-8") as f:
        f.write(text if text.endswith("\n") else text + "\n")


def note(log, text):
    line = f"[{ts()}] {text}"
    print(line, flush=True)
    write(log, line)


def clean(out):
    out = out.replace("\r\n", "\n")
    out = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", out)
    lines = []
    for line in out.split("\n"):
        lines.append(line.split("\r")[-1])
    return "\n".join(lines)


def sh(args, log=None, check=True, timeout=None, env=None, quiet=False, title=None):
    shown = title or " ".join(str(a) for a in args)
    if log:
        write(log, f"\n[{ts()}] $ {shown}")
    if not quiet:
        print(f"[{ts()}] $ {shown}", flush=True)
    p = subprocess.run([str(a) for a in args], cwd=ROOT, capture_output=True, timeout=timeout,
                       env={**os.environ, **(env or {})})
    out = clean(p.stdout.decode("utf-8", "replace") + p.stderr.decode("utf-8", "replace")).rstrip()
    if log and out:
        write(log, out)
    if not quiet and out:
        print(out, flush=True)
    if check and p.returncode != 0:
        raise SystemExit(f"команда завершилась с кодом {p.returncode}: {shown}")
    return out


class Compose:
    def __init__(self, env):
        self.env = env
        self.base = ["docker", "compose", "--project-directory", ROOT, "-f", ROOT / "docker-compose.yml"]

    def __call__(self, *args, **kw):
        return sh(self.base + list(args), env=self.env, **kw)

    def tool(self, log, *cmd, extra_env=None, timeout=None):
        envs = []
        for k, v in (extra_env or {}).items():
            envs += ["-e", f"{k}={v}"]
        return self(*(["run", "--rm", "-T"] + envs + ["tools"] + list(cmd)), log=log, timeout=timeout,
                    title="docker compose run tools " + " ".join(cmd))


def groups(log, *names):
    for g in names:
        sh(["docker", "exec", KAFKA, GROUPS_SH, "--bootstrap-server", BOOT, "--describe", "--group", g],
           log=log, check=False, quiet=True,
           title=f"kafka-consumer-groups.sh --bootstrap-server {BOOT} --describe --group {g}")


def group_state(group, topic):
    out = sh(["docker", "exec", KAFKA, GROUPS_SH, "--bootstrap-server", BOOT, "--describe", "--group", group],
             check=False, quiet=True)
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group and parts[1] == topic:
            cur = int(parts[3]) if parts[3].isdigit() else 0
            end = int(parts[4]) if parts[4].isdigit() else 0
            return cur, end, end - cur
    return 0, 0, 0


def sink_rows():
    try:
        return int((LOGS / "sink_rows.txt").read_text(encoding="utf-8").strip() or 0)
    except (OSError, ValueError):
        return 0


def last_metrics():
    path = LOGS / "metrics.csv"
    if not path.exists():
        return None
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows[-1] if rows else None


def running(name):
    out = sh(["docker", "inspect", "-f", "{{.State.Running}}", name], check=False, quiet=True)
    return out.strip() == "true"


def wait_healthy(name, timeout=300):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if sh(["docker", "inspect", "-f", "{{.State.Health.Status}}", name], check=False, quiet=True).strip() == "healthy":
            return
        time.sleep(3)
    raise SystemExit(f"{name} не стал healthy за {timeout} с")


def wait_log(name, pattern, timeout=900):
    t0 = time.time()
    while time.time() - t0 < timeout:
        out = sh(["docker", "logs", name], check=False, quiet=True)
        if re.search(pattern, out):
            return out
        if not running(name):
            print(out)
            raise SystemExit(f"контейнер {name} остановился")
        time.sleep(2)
    raise SystemExit(f"в журнале {name} не появилось '{pattern}' за {timeout} с")


def start_snapshots():
    stop = threading.Event()

    def snapshots():
        while not stop.wait(30):
            write("05_lag.txt", f"\n===== {ts()}")
            groups("05_lag.txt", "decision-service", "iceberg-sink")

    threading.Thread(target=snapshots, daemon=True).start()
    return stop


def failover_and_finish(compose, a, log, t_start, stop, cur, lag):
    fl = "05_failover.txt"
    note(fl, f"обработано {cur} вакансий (offset группы), лаг {lag}: принудительно останавливаю сервис модели (SIGKILL)")
    sh(["docker", "kill", "--signal", "SIGKILL", DECISION], log=fl)
    killed_at = time.time()
    groups(fl, "decision-service")
    half = a.pause // 2
    time.sleep(half)
    note(fl, f"сервис стоит {time.time() - killed_at:.0f} с")
    groups(fl, "decision-service")
    time.sleep(a.pause - half)
    note(fl, f"сервис стоит {time.time() - killed_at:.0f} с, запускаю снова тем же контейнером")
    sh(["docker", "start", DECISION], log=fl)
    record_restart(fl)
    finish(compose, a, log, t_start, stop)


def record_restart(fl):
    out = wait_log(DECISION, r"(?s)первое прочитанное сообщение.*первое прочитанное сообщение")
    restart = out[out.rfind("decision-service: модель"):]
    write(fl, "\n$ docker logs hw7-decision (после перезапуска, первые строки)\n" + "\n".join(restart.splitlines()[:8]))
    groups(fl, "decision-service")


def finish(compose, a, log, t_start, stop):
    batch_n = sum(1 for _ in open(ROOT / "data" / "batch.jsonl", encoding="utf-8"))
    t0 = time.time()
    while True:
        cur, end, lag = group_state("decision-service", "vacancies")
        if sink_rows() >= batch_n and end and lag == 0:
            break
        if not running(DECISION):
            raise SystemExit("сервис модели упал после перезапуска, см. docker logs hw7-decision")
        if time.time() - t0 > 4 * 3600:
            raise SystemExit("поток не закончился за 4 часа")
        time.sleep(10)
    note(log, f"все {batch_n} ответов в Iceberg" + (f", поток занял {time.time() - t_start:.0f} с вместе с остановкой" if t_start else ""))
    time.sleep(6)
    stop.set()
    write("05_lag.txt", f"\n===== {ts()} (итог)")
    groups("05_lag.txt", "decision-service", "iceberg-sink")
    groups(log, "decision-service", "iceberg-sink")
    compose("stop", "decision", "sink", "monitor", log=log)
    for name, file in [("hw7-decision", "04_decision.txt"), ("hw7-sink", "04_sink.txt"), ("hw7-monitor", "04_monitor.txt")]:
        write(file, sh(["docker", "logs", name], check=False, quiet=True))

    note("06_verify.txt", "Этап 5: проверка таблицы Iceberg и выгрузка ответов")
    compose.tool("06_verify.txt", "python", "-m", "hw7.verify")
    if not a.keep:
        compose("down", "--remove-orphans", log="06_verify.txt", check=False)
    note("06_verify.txt", "готово: журналы в logs/, ответы в answers/vacancy_answers.csv")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hw6", default=os.environ.get("HW6_DIR", str(ROOT.parent / "vk-de-hw6-iceberg-spark-frontend")))
    ap.add_argument("--check-models", default="d3:2b,tev1:0.8b")
    ap.add_argument("--model", default=None, help="модель потока; по умолчанию выбирает проверка на длинных вакансиях")
    ap.add_argument("--stop-at", type=int, default=75)
    ap.add_argument("--pause", type=int, default=120)
    ap.add_argument("--keep", action="store_true", help="не останавливать Kafka и Ollama в конце")
    ap.add_argument("--skip-check", action="store_true", help="не повторять проверку на длинных вакансиях")
    a = ap.parse_args()

    hw6 = Path(a.hw6).resolve()
    if not (hw6 / "warehouse" / "catalog.db").exists():
        raise SystemExit(f"нет каталога ДЗ 6: {hw6 / 'warehouse' / 'catalog.db'} (укажи --hw6 путь к репозиторию ДЗ 6)")
    LOGS.mkdir(exist_ok=True)
    for p in list(LOGS.glob("*.txt")) + [LOGS / "metrics.csv", LOGS / "sink_rows.txt"]:
        if p.exists() and not (a.skip_check and p.name.startswith("02_")):
            p.unlink()
    env = {"HW6_DIR": str(hw6)}
    compose = Compose(env)

    note("00_env.txt", f"репозиторий {ROOT}, каталог ДЗ 6 {hw6}")
    sh(["docker", "version", "--format", "Docker Engine {{.Server.Version}}, клиент {{.Client.Version}}"], log="00_env.txt")
    sh(["docker", "compose", "version"], log="00_env.txt")
    sh(["docker", "info", "--format", "CPU {{.NCPU}}, память {{.MemTotal}} байт, ОС {{.OperatingSystem}}"], log="00_env.txt")
    compose("down", "--remove-orphans", log="00_env.txt", check=False)
    compose("build", "tools", log="00_env.txt", timeout=1800)
    compose("up", "-d", "kafka", "ollama", log="00_env.txt", timeout=900)
    wait_healthy(KAFKA)
    sh(["docker", "exec", KAFKA, TOPICS_SH, "--version"], log="00_env.txt")
    sh(["docker", "exec", OLLAMA, "ollama", "-v"], log="00_env.txt")
    note("00_env.txt", "Kafka (1 контейнер, KRaft) и Ollama запущены")

    models = [m.strip() for m in a.check_models.split(",") if m.strip()]
    if a.model and a.model not in models:
        models.append(a.model)
    for m in models:
        out = sh(["docker", "exec", OLLAMA, "ollama", "pull", m], timeout=3600, quiet=True, title=f"ollama pull {m}")
        write("00_env.txt", f"\n[{ts()}] $ ollama pull {m}\n" + "\n".join(out.splitlines()[-4:]))
        note("00_env.txt", f"модель {m} загружена")
    sh(["docker", "exec", OLLAMA, "ollama", "list"], log="00_env.txt")

    note("01_batch.txt", "Этап 1: отбор вакансий из silver ДЗ 6")
    compose.tool("01_batch.txt", "python", "-m", "hw7.select_batch")

    decision_file = RESULTS / "long_check_decision.json"
    if not (a.skip_check and decision_file.exists()):
        note("02_long_check.txt", "Проверка моделей на 20 самых длинных вакансиях: формат по целому тексту и по частям")
        compose.tool("02_long_check.txt", "python", "-m", "hw7.long_check", extra_env={"CHECK_MODELS": ",".join(models)},
                     timeout=7200)
    decision = json.loads(decision_file.read_text(encoding="utf-8"))
    model = a.model or decision["model"]
    chunk_chars = str(decision["chunk_chars"])
    env.update(MODEL=model, CHUNK_CHARS=chunk_chars)

    note("03_topics.txt", "Этап 2: топики и схемы сообщений")
    for topic in ["vacancies", "answers"]:
        sh(["docker", "exec", KAFKA, TOPICS_SH, "--bootstrap-server", BOOT, "--create", "--if-not-exists", "--topic", topic,
            "--partitions", "1", "--replication-factor", "1", "--config", "retention.ms=-1",
            "--config", "retention.bytes=-1"], log="03_topics.txt")
    sh(["docker", "exec", KAFKA, TOPICS_SH, "--bootstrap-server", BOOT, "--describe"], log="03_topics.txt")
    for name in ["vacancy", "answer"]:
        write("03_topics.txt", f"\n$ cat schemas/{name}.schema.json\n" + (ROOT / "schemas" / f"{name}.schema.json").read_text(encoding="utf-8"))

    log = "04_stream.txt"
    note(log, f"Этап 4: поток. Модель {model}, нарезка {chunk_chars} символов (0 = целиком), остановка после {a.stop_at} вакансий на {a.pause} с")
    compose.tool(log, "python", "-m", "hw7.sink", "--init")
    compose("up", "-d", "--no-deps", "monitor", "sink", "decision", log=log)
    wait_log(DECISION, r"транзакционный producer .* готов", timeout=900)
    note(log, "сервис модели готов, запускаю отправителя")

    stop = start_snapshots()
    t_start = time.time()
    compose("run", "--rm", "-T", "producer", log="04_producer.txt", timeout=1800, title="docker compose run producer")
    note(log, f"отправитель закончил за {time.time() - t_start:.0f} с")
    groups(log, "decision-service")

    while True:
        cur, end, lag = group_state("decision-service", "vacancies")
        if cur >= a.stop_at:
            break
        if not running(DECISION):
            raise SystemExit("сервис модели упал до теста остановки, см. docker logs hw7-decision")
        time.sleep(2)
    failover_and_finish(compose, a, log, t_start, stop, cur, lag)

if __name__ == "__main__":
    main()
