import math
import os
import re
import time

import requests

from hw7.common import FORMATS, GRADES, OLLAMA_URL

FORMAT_MIN_P = float(os.environ.get("FORMAT_MIN_P", "0.5"))

GRADE_Q = {
    "type": "choice",
    "instructions": "Какой грейд (уровень) специалиста нужен по этой вакансии? Учитывай название, требуемый опыт и обязанности.",
    "criteria": {
        "junior": "начинающий или младший разработчик, стажёр, опыт до 1-2 лет",
        "middle": "разработчик среднего уровня, опыт примерно 2-4 года, самостоятельно решает задачи",
        "senior": "старший или ведущий разработчик, опыт от 4-5 лет, архитектура, наставничество",
        "lead": "руководитель команды, тимлид или техлид, управляет людьми",
    },
}
FORMAT_Q = {
    "type": "choice",
    "instructions": "Какой формат работы указан в этом тексте вакансии?",
    "criteria": {
        "офис": "работа в офисе работодателя",
        "гибрид": "гибридный формат: часть дней в офисе, часть дней удалённо",
        "удалённо": "полностью удалённая работа из дома или из любого города",
        "не указано": "в этом тексте формат работы не указан",
    },
}


class ModelError(RuntimeError):
    def __init__(self, status, body):
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status
        self.body = body


def ask(model, state, questions, timeout=600):
    t0 = time.perf_counter()
    r = requests.post(f"{OLLAMA_URL}/v1/systemone",
                      json={"model": model, "state": state, "questions": questions, "keep_alive": -1},
                      timeout=timeout)
    ms = (time.perf_counter() - t0) * 1000
    if r.status_code != 200:
        raise ModelError(r.status_code, r.text)
    return r.json(), ms


def ask_retry(model, state, questions, attempts=3):
    for i in range(attempts):
        try:
            return ask(model, state, questions)
        except ModelError as e:
            if e.status < 500 or i == attempts - 1:
                raise
        except requests.RequestException:
            if i == attempts - 1:
                raise
        time.sleep(2 * (i + 1))


def split_chunks(text, size):
    text = re.sub(r"\s+", " ", text or "").strip()
    if size <= 0 or len(text) <= size:
        return [text]
    sentences = re.split(r"(?<=[.!?;:])\s+", text)
    pieces = []
    for s in sentences:
        while len(s) > size:
            cut = s.rfind(" ", 0, size)
            cut = cut if cut > size // 2 else size
            pieces.append(s[:cut].strip())
            s = s[cut:].strip()
        if s:
            pieces.append(s)
    chunks, cur = [], ""
    for p in pieces:
        if cur and len(cur) + 1 + len(p) > size:
            chunks.append(cur)
            cur = p
        else:
            cur = f"{cur} {p}".strip()
    if cur:
        chunks.append(cur)
    return chunks


def whole_state(name, description):
    return f"Название вакансии: {name}\n\nОписание вакансии:\n{description}"


def chunk_state(name, chunk, i, n):
    return f"Название вакансии: {name}\n\nФрагмент описания {i} из {n}:\n{chunk}"


def confidence(p):
    vals = [v for v in p.values() if v > 0]
    if len(p) < 2:
        return 1.0
    h = -sum(v * math.log(v) for v in vals)
    return 1 - h / math.log(len(p))


def merge_grade(parts):
    acc = {g: 0.0 for g in GRADES}
    total = 0.0
    for a in parts:
        w = a.get("confidence", 0.0) + 0.05
        for g in GRADES:
            acc[g] += w * a["probabilities"].get(g, 0.0)
        total += w
    acc = {g: v / total for g, v in acc.items()}
    best = max(GRADES, key=lambda g: acc[g])
    return best, acc[best], acc


def merge_format(parts):
    picks = [(a["choice"], a["probabilities"].get(a["choice"], 0.0)) for a in parts]
    explicit = [(p, c) for c, p in picks if c in ("удалённо", "гибрид") and p >= FORMAT_MIN_P]
    if explicit:
        p, c = max(explicit)
        return c, p
    office = [p for c, p in picks if c == "офис" and p >= FORMAT_MIN_P]
    if office:
        return "офис", max(office)
    na = [a["probabilities"].get("не указано", 0.0) for a in parts]
    return "не указано", sum(na) / len(na)


def decide(model, name, description, chunk_chars):
    chunks = split_chunks(description, chunk_chars) if chunk_chars else [re.sub(r"\s+", " ", description or "").strip()]
    grade_parts, format_parts, total_ms = [], [], 0.0
    for i, ch in enumerate(chunks, 1):
        state = whole_state(name, ch) if len(chunks) == 1 else chunk_state(name, ch, i, len(chunks))
        resp, ms = ask_retry(model, state, {"grade": GRADE_Q, "work_format": FORMAT_Q})
        total_ms += ms
        grade_parts.append(resp["answers"]["grade"])
        format_parts.append(resp["answers"]["work_format"])
    grade, grade_p, _ = merge_grade(grade_parts)
    fmt, fmt_p = merge_format(format_parts)
    return dict(grade=grade, grade_confidence=round(grade_p, 4), work_format=fmt,
                work_format_confidence=round(fmt_p, 4), chunks=len(chunks), inference_ms=int(round(total_ms)),
                per_chunk=[(g["choice"], f["choice"], round(f["probabilities"].get(f["choice"], 0), 3))
                           for g, f in zip(grade_parts, format_parts)])


def warm_up(model):
    t0 = time.perf_counter()
    ask_retry(model, "Название вакансии: Frontend-разработчик\n\nОписание вакансии:\nРабота в офисе.",
              {"work_format": FORMAT_Q})
    return time.perf_counter() - t0


def ollama_version():
    r = requests.get(f"{OLLAMA_URL}/api/version", timeout=30)
    return r.json().get("version")
