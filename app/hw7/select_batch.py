import json

from hw7.common import BATCH_FILE, BATCH_SIZE, SILVER, catalog, say


def main():
    cat = catalog()
    table = cat.load_table(SILVER)
    snap = table.current_snapshot()
    say(f"источник: {SILVER} (каталог ДЗ 6), snapshot {snap.snapshot_id}, строк {snap.summary['total-records']}")
    df = table.scan(selected_fields=("vacancy_id", "published_at", "name", "description",
                                     "experience", "schedule", "area")).to_pandas()
    df = df.sort_values(["published_at", "vacancy_id"], ascending=[False, False]).reset_index(drop=True)
    uniq = df.drop_duplicates("description", keep="first")
    say(f"1. сортировка: published_at по убыванию, затем vacancy_id по убыванию; всего {len(df)}")
    say(f"2. дедупликация по точному совпадению description: осталось {len(uniq)}, убрано повторов {len(df) - len(uniq)}")
    batch = uniq.head(BATCH_SIZE)
    window = df[df.published_at >= batch.published_at.min()]
    say(f"3. первые {BATCH_SIZE}: published_at {batch.published_at.min()} .. {batch.published_at.max()}; "
        f"в этом окне дат было {len(window)} вакансий, повторов описаний среди них {len(window) - window.description.nunique()}")
    BATCH_FILE.parent.mkdir(exist_ok=True)
    with open(BATCH_FILE, "w", encoding="utf-8") as f:
        for r in batch.itertuples(index=False):
            f.write(json.dumps(dict(vacancy_id=int(r.vacancy_id), published_at=str(r.published_at), name=r.name,
                                    description=r.description, experience=r.experience, schedule=r.schedule,
                                    area=r.area), ensure_ascii=False) + "\n")
    lens = batch.description.str.len()
    say(f"записано {len(batch)} вакансий в {BATCH_FILE.relative_to(BATCH_FILE.parents[1])}; уникальных id {batch.vacancy_id.nunique()}, "
        f"уникальных описаний {batch.description.nunique()}")
    say(f"длина описания, символов: min {lens.min()}, медиана {int(lens.median())}, max {lens.max()}")
    print("\nпервые 10 и последние 3 строки батча:")
    show = batch[["vacancy_id", "published_at", "name"]].copy()
    show["name"] = show["name"].str.slice(0, 60)
    print(show.head(10).to_string(index=False))
    print("...")
    print(show.tail(3).to_string(index=False, header=False))
    print("\nschedule в батче:", batch.schedule.value_counts().to_dict())
    print("experience в батче:", batch.experience.value_counts().to_dict())


if __name__ == "__main__":
    main()
