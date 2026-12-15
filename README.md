# ДЗ 7. Потоковая обработка больших данных: Kafka, decision model и Iceberg

Инженерия данных, VK Education. Московкин Александр Николаевич, ИСУ 472264, группа J3312.
Вариант 8: «Программист, разработчик», Frontend.

Вакансии сегмента из слоя silver ДЗ 6 идут через Kafka в сервис модели. Decision model в Ollama
определяет грейд и формат работы, ответы через второй топик попадают в таблицу Iceberg
`stream.vacancy_answers` в каталоге ДЗ 6.

```text
silver ДЗ 6 --(этап 1)--> data/batch.jsonl --producer--> [vacancies] --decision-service--> [answers] --sink--> Iceberg
                                                                         | Ollama /v1/systemone
```

**Отчёт:** [`report/report.pdf`](report/report.pdf). **Ответы модели из Iceberg:** [`answers/vacancy_answers.csv`](answers/vacancy_answers.csv).

## Результаты прогона (11.12.2026, Docker Desktop, 16 CPU, модель на CPU)

| Что | Итог (журнал) |
|---|---|
| Этап 1 | 150 вакансий из 4 900 после дедупликации описаний, 12-14.09.2024 (`logs/01_batch.txt`) |
| Kafka | 4.1.0, KRaft, один контейнер; топики `vacancies`, `answers`, хранение без срока (`logs/03_topics.txt`) |
| Модель | `d3:2b` в Ollama 0.40.21, выбрана против `tev1:0.8b` на 20 длинных вакансиях (`logs/02_long_check.txt`) |
| Нарезка | части по 1 200 символов: формат изменился в 1 из 20, время x1,48 |
| Скорость | 1,0 вакансии/мин, 60 с модели на вакансию (`logs/06_verify.txt`) |
| Лаг | максимум 150, средний 74,7, в конце 0 (`logs/05_lag.txt`, `logs/metrics.csv`) |
| Остановка | `SIGKILL` на offset 75, 2 мин 16 с простоя, продолжение с offset 75 (`logs/05_failover.txt`) |
| Целостность | Iceberg 150 строк, 0 дублей, 0 потерь (`logs/06_verify.txt`) |

`logs/run1_no_failover/` - первый прогон, где поток прошёл целиком, но тест остановки не запустился (разбор в отчёте).

## Состав

| путь | что это |
|---|---|
| `docker-compose.yml` | Kafka 4.1 (KRaft, один контейнер), Ollama, сервисы приложения |
| `schemas/vacancy.schema.json`, `schemas/answer.schema.json` | JSON Schema сообщений топиков `vacancies` и `answers` |
| `app/hw7/select_batch.py` | этап 1: 150 вакансий из silver ДЗ 6 по правилам задания -> `data/batch.jsonl` |
| `app/hw7/long_check.py` | проверка моделей на 20 самых длинных вакансиях: формат по целому тексту и по частям |
| `app/hw7/producer.py` | сервис 1: отправляет вакансии по одной в `vacancies` |
| `app/hw7/decision_service.py` | сервис 2: группа `decision-service`, два вопроса к модели, ответ в `answers` в одной транзакции с offset |
| `app/hw7/sink.py` | сервис 3: группа `iceberg-sink`, дописывает ответы в Iceberg, offset фиксирует после записи |
| `app/hw7/monitor.py` | раз в 2 с пишет offset и лаг групп в `logs/metrics.csv` |
| `app/hw7/verify.py` | этап 5: потери и дубли, выгрузка `answers/vacancy_answers.csv`, скорость и лаг |
| `run_all.py`, `run_all.ps1` | весь прогон, включая остановку сервиса модели посреди работы |
| `finish_run.py` | завершение уже идущего потока, если оркестратор оборвался после перезапуска сервиса модели |
| `logs/`, `results/`, `answers/` | журналы, результаты, файл ответов модели |

## Запуск (Windows, Docker Desktop)

Нужны Docker Desktop (не меньше 6 ГБ памяти для Docker), Python 3 (только стандартная библиотека)
и репозиторий ДЗ 6 рядом (`..\vk-de-hw6-iceberg-spark-frontend` с папкой `warehouse`). В PowerShell из папки репозитория:

```powershell
powershell -ExecutionPolicy Bypass -File .\run_all.ps1
# другой путь к ДЗ 6:  .\run_all.ps1 --hw6 D:\path\vk-de-hw6-iceberg-spark-frontend
```

Скрипт поднимает Kafka и Ollama, скачивает модели (`d3:2b` около 3,2 ГБ и `tev1:0.8b` около 0,8 ГБ),
отбирает батч, проверяет модели на длинных вакансиях, создаёт топики, запускает сервисы, отправляет вакансии,
после 75 обработанных вакансий убивает сервис модели (`docker kill`), ждёт 2 минуты, запускает его снова,
дожидается всех ответов в Iceberg и проверяет таблицу. Всё пишется в `logs/`. Время зависит от процессора,
на CPU около 2,5 часов для 150 вакансий (модель тратит около минуты на вакансию).
Ключ `--skip-check` пропускает проверку на длинных вакансиях (около часа) и берёт решение из `results/long_check_decision.json`.
