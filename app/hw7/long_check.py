import json
import os
import re
import time

import pandas as pd

from hw7.common import CHUNK_CHARS, REPO, read_batch, say
from hw7.model_client import (FORMAT_Q, GRADE_Q, ModelError, ask, chunk_state, merge_format, merge_grade,
                              ollama_version, split_chunks, warm_up, whole_state)

MODELS = [m.strip() for m in os.environ.get("CHECK_MODELS", "d3:2b,tev1:0.8b").split(",") if m.strip()]
N_LONGEST = int(os.environ.get("N_LONGEST", "20"))
RESULTS = REPO / "results"


def keyword_format(text):
    t = text.lower().replace("ё", "е")
    found = {}
    for label, pat in [("гибрид", r"гибрид|hybrid"),
                       ("удалённо", r"удаленн|удаленк|remote|из любой точки|из дома"),
                       ("офис", r"\bофис|\bв офисе")]:
        m = re.search(pat, t)
        if m:
            found[label] = m.start() / max(len(t), 1)
    for label in ["гибрид", "удалённо", "офис"]:
        if label in found:
            return label, found[label]
    return "не указано", None


def run_whole(model, name, desc):
    t0 = time.perf_counter()
    try:
        resp, _ = ask(model, whole_state(name, desc), {"grade": GRADE_Q, "work_format": FORMAT_Q})
    except ModelError as e:
        return dict(ok=False, error=f"HTTP {e.status}", ms=(time.perf_counter() - t0) * 1000)
    a = resp["answers"]
    return dict(ok=True, format=a["work_format"]["choice"],
                format_p=a["work_format"]["probabilities"][a["work_format"]["choice"]],
                grade=a["grade"]["choice"], tokens=resp.get("usage", {}).get("input_tokens"),
                ms=(time.perf_counter() - t0) * 1000)


def run_chunks(model, name, desc):
    parts = split_chunks(desc, CHUNK_CHARS)
    t0 = time.perf_counter()
    g, f = [], []
    try:
        for i, ch in enumerate(parts, 1):
            resp, _ = ask(model, chunk_state(name, ch, i, len(parts)), {"grade": GRADE_Q, "work_format": FORMAT_Q})
            g.append(resp["answers"]["grade"])
            f.append(resp["answers"]["work_format"])
    except ModelError as e:
        return dict(ok=False, error=f"HTTP {e.status}", ms=(time.perf_counter() - t0) * 1000, chunks=len(parts))
    fmt, fmt_p = merge_format(f)
    grade, _, _ = merge_grade(g)
    return dict(ok=True, format=fmt, format_p=fmt_p, grade=grade, chunks=len(parts),
                per_chunk="/".join(x["choice"] for x in f), ms=(time.perf_counter() - t0) * 1000)


def main():
    say(f"Ollama {ollama_version()}, модели: {MODELS}, длина части: {CHUNK_CHARS} символов")
    batch = read_batch()
    longest = sorted(batch, key=lambda v: len(v["description"]), reverse=True)[:N_LONGEST]
    say(f"{N_LONGEST} самых длинных вакансий батча: {len(longest[-1]['description'])}..{len(longest[0]['description'])} символов")
    rows = []
    for model in MODELS:
        try:
            say(f"== {model}: загрузка модели {warm_up(model):.1f} с")
        except Exception as e:
            say(f"== {model}: модель недоступна ({e}), пропускаю")
            continue
        for v in longest:
            ref, pos = keyword_format(v["name"] + " " + v["description"])
            w = run_whole(model, v["name"], v["description"])
            c = run_chunks(model, v["name"], v["description"])
            row = dict(model=model, vacancy_id=v["vacancy_id"], chars=len(v["description"]), schedule=v["schedule"],
                       keyword_ref=ref, keyword_pos=None if pos is None else round(pos, 2),
                       whole_ok=w["ok"], whole_format=w.get("format", w.get("error")), whole_grade=w.get("grade"),
                       whole_tokens=w.get("tokens"), whole_ms=round(w["ms"]),
                       chunks=c.get("chunks"), chunk_ok=c["ok"], chunk_format=c.get("format", c.get("error")),
                       chunk_grade=c.get("grade"), per_chunk=c.get("per_chunk"), chunk_ms=round(c["ms"]))
            rows.append(row)
            say(f"{model} {v['vacancy_id']} {row['chars']} симв.: целиком {row['whole_format']} ({row['whole_ms']} мс), "
                f"по {row['chunks']} частям {row['chunk_format']} [{row['per_chunk']}] ({row['chunk_ms']} мс), "
                f"ключевые слова: {ref}, schedule: {v['schedule']}")
    df = pd.DataFrame(rows)
    RESULTS.mkdir(exist_ok=True)
    df.to_csv(RESULTS / "long_check.csv", index=False)
    summary = []
    for model, g in df.groupby("model", sort=False):
        both = g[g.whole_ok & g.chunk_ok]
        remote = g[g.schedule == "Удаленная работа"]
        summary.append(dict(
            model=model, vacancies=len(g), whole_errors=int((~g.whole_ok).sum()), chunk_errors=int((~g.chunk_ok).sum()),
            format_changed=int((both.whole_format != both.chunk_format).sum()),
            grade_changed=int((both.whole_grade != both.chunk_grade).sum()),
            whole_ms_mean=round(both.whole_ms.mean()) if len(both) else None,
            chunk_ms_mean=round(both.chunk_ms.mean()) if len(both) else None,
            time_ratio=round(both.chunk_ms.sum() / both.whole_ms.sum(), 2) if len(both) else None,
            whole_vs_keywords=int((g.whole_format == g.keyword_ref).sum()),
            chunk_vs_keywords=int((g.chunk_format == g.keyword_ref).sum()),
            remote_by_schedule=len(remote),
            whole_remote_hits=int((remote.whole_format == "удалённо").sum()),
            chunk_remote_hits=int((remote.chunk_format == "удалённо").sum()),
            mean_chunks=round(g.chunks.mean(), 2)))
    s = pd.DataFrame(summary)
    s.to_csv(RESULTS / "long_check_summary.csv", index=False)
    print("\nитог проверки на длинных вакансиях:")
    print(s.T.to_string(header=False))
    usable = s[s.chunk_errors == 0]
    if usable.empty:
        raise SystemExit("ни одна модель не ответила по частям")
    best = usable.sort_values(["chunk_vs_keywords", "chunk_remote_hits", "chunk_ms_mean"],
                              ascending=[False, False, True]).iloc[0]
    chunk = bool(best.whole_errors > 0 or (best.chunk_vs_keywords >= best.whole_vs_keywords and best.format_changed > 0))
    decision = dict(model=best.model, chunk=chunk, chunk_chars=CHUNK_CHARS if chunk else 0,
                    reason=(f"модель {best.model}: по частям совпало с ключевыми словами {best.chunk_vs_keywords}/{best.vacancies}, "
                            f"целиком {best.whole_vs_keywords}/{best.vacancies}; ответ изменился в {best.format_changed}; "
                            f"ошибок целиком {best.whole_errors}; время x{best.time_ratio}"))
    (RESULTS / "long_check_decision.json").write_text(json.dumps(decision, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\nрешение для сервиса:", json.dumps(decision, ensure_ascii=False))


if __name__ == "__main__":
    main()
