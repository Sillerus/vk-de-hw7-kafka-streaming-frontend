import json
from datetime import datetime

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from hw7.common import (ANSWERS_CSV, ANSWERS_TABLE, BOOTSTRAP, REPO, TOPIC_ANSWERS, TOPIC_VACANCIES,
                        catalog, read_batch, say)
from hw7.long_check import keyword_format


def read_topic(topic, isolation):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"hw7-verify-{isolation}", "enable.auto.commit": False,
                  "isolation.level": isolation})
    tp = TopicPartition(topic, 0, 0)
    end = c.get_watermark_offsets(tp, timeout=10)[1]
    c.assign([tp])
    out, idle = [], 0
    while idle < 5:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            idle += 1
            continue
        idle = 0
        out.append(json.loads(msg.value()))
    c.close()
    return out, end


def lag_from_snapshots():
    path = REPO / "logs" / "05_lag.txt"
    if not path.exists():
        return {}
    rows, t = [], None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("====="):
            t = line.split()[1]
        parts = line.split()
        if len(parts) >= 6 and parts[0] == "decision-service" and parts[1] == TOPIC_VACANCIES:
            cur = int(parts[3]) if parts[3].isdigit() else 0
            end = int(parts[4]) if parts[4].isdigit() else 0
            rows.append(dict(time=t, current_offset=cur, log_end_offset=end, lag=end - cur))
    if not rows:
        return {}
    df = pd.DataFrame(rows)
    df.to_csv(REPO / "results" / "lag_timeline.csv", index=False)
    busy = df[df.lag > 0]
    return dict(samples=len(df), max_lag=int(df.lag.max()), mean_lag_while_busy=round(float(busy.lag.mean()), 1) if len(busy) else 0,
                final_lag=int(df.lag.iloc[-1]))


def main():
    batch = read_batch()
    sent = {v["vacancy_id"] for v in batch}
    say(f"отправлено в поток: {len(batch)} вакансий, уникальных id {len(sent)}")

    vac, vac_end = read_topic(TOPIC_VACANCIES, "read_committed")
    say(f"топик {TOPIC_VACANCIES}: сообщений {len(vac)}, end offset {vac_end}, уникальных id {len({m['vacancy_id'] for m in vac})}")
    ans_c, ans_end = read_topic(TOPIC_ANSWERS, "read_committed")
    ans_u, _ = read_topic(TOPIC_ANSWERS, "read_uncommitted")
    ids_c = [m["vacancy_id"] for m in ans_c]
    say(f"топик {TOPIC_ANSWERS}: end offset {ans_end} (вместе с маркерами транзакций); "
        f"подтверждённых ответов {len(ans_c)}, уникальных id {len(set(ids_c))}; "
        f"с неподтверждёнными (read_uncommitted) {len(ans_u)}, из них отменённых транзакций {len(ans_u) - len(ans_c)}")

    table = catalog().load_table(ANSWERS_TABLE)
    df = table.scan().to_pandas()
    ids = df.vacancy_id.tolist()
    dups = df[df.vacancy_id.duplicated(keep=False)]
    missing = sorted(sent - set(ids))
    extra = sorted(set(ids) - sent)
    say(f"Iceberg {ANSWERS_TABLE}: строк {len(df)}, уникальных vacancy_id {df.vacancy_id.nunique()}, "
        f"дублей {len(dups)}, потерянных {len(missing)}, лишних {len(extra)}, снапшотов {len(table.metadata.snapshots)}")
    ok = len(df) == len(sent) and not len(dups) and not missing and not extra
    say("ИТОГ: " + ("ни одна вакансия не потеряна и не записана дважды" if ok else
                    f"есть расхождения: потеряны {missing[:10]}, дубли {dups.vacancy_id.unique()[:10].tolist()}, лишние {extra[:10]}"))

    df = df.sort_values(["answered_at", "vacancy_id"]).reset_index(drop=True)
    ANSWERS_CSV.parent.mkdir(exist_ok=True)
    df[[f.name for f in table.schema().fields]].to_csv(ANSWERS_CSV, index=False, encoding="utf-8")
    say(f"выгружено в {ANSWERS_CSV.relative_to(REPO)}: {len(df)} строк, колонки {list(df.columns)}")

    t = pd.to_datetime(df.answered_at.map(lambda s: datetime.fromisoformat(s)))
    gaps = t.diff().dt.total_seconds()
    gap_i = int(gaps.idxmax())
    total = (t.iloc[-1] - t.iloc[0]).total_seconds()
    pause = gaps.iloc[gap_i]
    active = total - pause
    speed_total = (len(df) - 1) / total * 60
    speed_active = (len(df) - 2) / active * 60 if active > 0 else None
    say(f"время ответов: {t.iloc[0].strftime('%H:%M:%S')} .. {t.iloc[-1].strftime('%H:%M:%S')}, {total:.0f} с; "
        f"самый длинный промежуток {pause:.0f} с между ответами #{gap_i} и #{gap_i + 1} (остановка сервиса)")
    say(f"скорость: {speed_total:.2f} вакансий/мин с учётом остановки, {speed_active:.2f} вакансий/мин без неё; "
        f"среднее время модели на вакансию {df.inference_ms.mean() / 1000:.2f} с, частей в среднем {df.chunks.mean():.2f}")

    lag = lag_from_snapshots()
    if lag:
        say(f"лаг группы decision-service по снимкам kafka-consumer-groups.sh (logs/05_lag.txt): {lag}")

    ref = pd.DataFrame(batch)[["vacancy_id", "experience", "schedule", "name", "description"]]
    q = df.merge(ref, on="vacancy_id")
    q["keyword_ref"] = [keyword_format(n + " " + d)[0] for n, d in zip(q.name, q.description)]
    print("\nгрейд по модели против опыта в вакансии (experience):")
    print(pd.crosstab(q.experience, q.grade).to_string())
    print("\nформат по модели против графика в вакансии (schedule):")
    print(pd.crosstab(q.schedule, q.work_format).to_string())
    print("\nформат по модели против ключевых слов в тексте:")
    print(pd.crosstab(q.keyword_ref, q.work_format).to_string())
    agree = float((q.keyword_ref == q.work_format).mean())
    remote = q[q.schedule == "Удаленная работа"]
    summary = dict(sent=len(batch), topic_vacancies=len(vac), answers_committed=len(ans_c), answers_with_aborted=len(ans_u),
                   iceberg_rows=len(df), iceberg_unique=int(df.vacancy_id.nunique()), duplicates=int(len(dups)),
                   missing=len(missing), extra=len(extra), ok=ok, snapshots=len(table.metadata.snapshots),
                   speed_per_min_total=round(speed_total, 2), speed_per_min_active=round(speed_active, 2) if speed_active else None,
                   pause_seconds=round(pause), duration_seconds=round(total), mean_inference_s=round(df.inference_ms.mean() / 1000, 2),
                   mean_chunks=round(df.chunks.mean(), 2), grade_counts=df.grade.value_counts().to_dict(),
                   format_counts=df.work_format.value_counts().to_dict(), keyword_agreement=round(agree, 3),
                   remote_by_schedule=len(remote), remote_hits=int((remote.work_format == "удалённо").sum()), lag=lag)
    (REPO / "results").mkdir(exist_ok=True)
    (REPO / "results" / "verify.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n" + json.dumps(summary, ensure_ascii=False, indent=1))
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
