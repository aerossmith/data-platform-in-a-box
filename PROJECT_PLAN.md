# Data Platform in a Box — План проекта

Версия: 3.3
Дата: июль 2026

---

## Цель

Локальная DWH/BI платформа в Docker Compose с реальной полезной нагрузкой,
поднимаемая одной командой. Используется как:

- рабочий стенд для аналитики реальных данных рынка труда
- фундамент для AI/DevOps-проектов (RAG, Text-to-SQL, AIOps)
- portfolio-демонстрация платформенных навыков (DevOps + Data)

---

## Текущий статус

| # | Этап | Статус |
|---|------|--------|
| 1 | Core — PostgreSQL + ClickHouse + Redis | ✅ готово |
| 2 | Monitoring — Prometheus + Grafana + Alertmanager + exporters | ✅ готово |
| 2.5 | CI — GitHub Actions, статический lint | ✅ готово |
| 3 | Orchestration — Airflow 3.x + ingest HH.ru → bronze | ✅ готово |
| 4 | Transform — dbt bronze → silver → gold, автозапуск из Airflow | ✅ готово |
| 5 | Grafana: технические дашборды ClickHouse + Airflow | ✅ готово |
| 6 | Superset — дашборд поверх gold-витрин | ⏳ |
| 7 | `make demo` — one-command deploy с данными | ⏳ |
| 8 | AI-слой — Qdrant + RAG поверх runbooks | ⏳ |
| 9 | AIOps-lite — Alertmanager → n8n → LLM → Telegram | ⏳ |
| 10 | Второй коннектор — HuggingFace | ⏳ |
| 11 | Финальный README, диаграмма, скриншоты | ⏳ |

---

## Контрольный успешный прогон шага 4

### Multi-source unified contract

- dbt run/test staging: 2 модели, 26 тестов PASS
- dbt run/test silver: 3 модели, 20 тестов PASS
- dbt run/test gold: 2 модели, 8 тестов PASS
- Airflow `dbt_hh_transform` manual run `manual__2026-07-10T09:39:00.775958+00:00_j2dQGi66` — success
- `silver_hh_vacancies`: 19180 строк, grain `(snapshot_id, vacancy_id)` уникален
- `silver_trudvsem_vacancies`: 2302 строки, grain `(snapshot_id, vacancy_id)` уникален
- `silver_vacancies_unified`: 21482 строки, grain `(source, snapshot_id, vacancy_id)` уникален
- `gold_vacancies_latest`: 1481 строка, grain `(source, vacancy_id)` уникален
- HH salary parser нормализует NBSP/narrow NBSP; медиана HH RUB в Gold стала 230000, а не `200`
- One-time cleanup старых отключённых системных логов ClickHouse освободил память: ClickHouse вернулся примерно к 1.0 GiB RSS, фоновые merge пустые

### HH-only контрольный прогон

- ingest run: `manual__2026-06-29T10:01:46+00:00` — success
- dbt run: `manual__2026-06-29T10:10:37+00:00` — success
- snapshot_id: `a87ffbd8-cac0-4ac5-a81a-aa1131437cf3`
- bronze: 432 строки, 6 комбинаций (полный снапшот)
- silver: 380 строк, grain `(snapshot_id, vacancy_id)` уникален
- staging tests: 17/17 PASS
- silver tests: 5/5 PASS
- partial_rows_in_silver: 0 (фильтр complete_snapshots работает)
- gold_skills_top: 422 строки
- ни одного `SIGKILL` / `MEMORY_LIMIT_EXCEEDED` в логах

---

## Что сделано (детали)

### Шаг 1 — Core
PostgreSQL 16-alpine + ClickHouse 24-alpine + Redis 7-alpine. Init-скрипты,
healthcheck-и, сетевая изоляция. Профиль `core`.

### Шаг 2 — Monitoring
Prometheus 2.54, Grafana 11.2, Alertmanager 0.27, node-exporter, cAdvisor,
postgres-exporter. ClickHouse отдаёт метрики на `:9363` через `<prometheus>`
конфиг. StatsD-exporter в профиле `core` (обслуживает Airflow всегда).

### Шаг 2.5 — CI
GitHub Actions: `docker compose config`, `yamllint`, `xmllint`, `jq empty`,
`sqlfluff`. Без контейнеров, ~25 сек.

### Шаг 3 — Orchestration (E + L)
Airflow 3.0.3-python3.12, CeleryExecutor, 6 контейнеров. DAG
`hh_vacancies_snapshot` — cron `0 */4 * * *`. 6 срезов: DevOps Engineer +
Platform Engineer × msk + spb + remote. curl_cffi `impersonate=chrome120`
+ warmup-flow + HTML fallback. Retry-safe вставка.

### Шаг 4 — Transform (T) + защита целостности

**dbt-проект:**
- три базы: `dpib` (bronze) / `dpib_silver` (staging + silver) / `dpib_gold`
- `stg_hh_vacancies` view с JSONExtract + quality_score
- `silver_hh_vacancies` table с dedup по `(snapshot_id, vacancy_id)`
- `stg_trudvsem_vacancies` view и `silver_trudvsem_vacancies` table
- `silver_vacancies_unified` table — общий контракт двух источников
- `gold_vacancies_latest` table — latest-вакансии HH + «Работа России»
- `gold_skills_top` table с argMax по latest-снапшоту
- 22 теста (`data_tests:` синтаксис), все зелёные

**Airflow DAG `dbt_hh_transform`:**
- 8 задач: `check_bronze → dbt_deps → run/test staging → run/test silver → run gold → check_silver`
- Запускается автоматически через `TriggerDagRunOperator` из ingest
- Кеш `dbt_packages` в `/tmp/dbt-packages-cache` (~5 сек вместо 2-3 мин)

**Архитектурные решения по итогам отладки (важно для портфолио):**

1. **ingest переиспользует один `curl_cffi.Session`** — раньше на каждую
   detail-страницу создавался новый Session, который не закрывался. Это
   приводило к утечке libcurl-handle и `SIGKILL` воркера. Сейчас warmup
   возвращает session, его передают во все downstream-функции.

2. **`BeautifulSoup` освобождается через `decompose()`** — после извлечения
   данных явно вызывается в `try/finally`. Без этого парсеры держали
   деревья DOM в памяти.

3. **`session.close()` в `finally`** в `ingest_combo` — гарантирует
   освобождение даже при exception.

4. **Лимиты контейнеров:**
   - `airflow-worker` `mem_limit=1536m` (было `1g` — не хватало на
     detail-fetch + insert одновременно)
   - `clickhouse` `mem_limit=3g` (было `2g` — упирался при параллельных
     analytical-запросах)
   - `AIRFLOW__CELERY__WORKER_CONCURRENCY=1` — последовательное выполнение
     mapped-задач, избегаем concurrent INSERT в ClickHouse

5. **`snapshot_id` передаётся через `TriggerDagRunOperator.conf`** —
   `dbt_hh_transform` трансформирует именно завершённый снапшот, не
   "последнюю запись по `ingested_at`" (которая может быть частичной от
   упавшего предыдущего рана).

6. **`check_bronze` требует 6 комбинаций** — явно падает с понятной ошибкой
   если переданный snapshot_id частичный (`combos < 6`). Защищает от
   пропуска проблемы при ручных перезапусках.

7. **Silver исключает частичные снапшоты через `complete_snapshots` CTE** —
   `HAVING uniqExact(concat(search_text, '|', search_area)) = 6`. Это
   защита на уровне модели: даже если кто-то запустит dbt вручную при
   частичных данных в bronze, silver-таблица останется чистой.

8. **`threads: 1` задан в `dbt/profiles.yml`** — не флагом в командах.
   Причина: `dbt deps` не поддерживает `--threads`, а параллельные
   тесты `accepted_values` на staging view с `JSONExtract` упираются в
   `MEMORY_LIMIT_EXCEEDED`. Профильная настройка применяется к `run/test`
   но не ломает `deps`.

9. **`dbt deps` запускается без `--threads`** — общий `PF` в DAG-е не
   содержит флаг, threads берётся из профиля только где поддерживается.

10. **`config/clickhouse/system-logs.xml`** — отключены `text_log`,
    `metric_log`, `asynchronous_metric_log`, `trace_log`,
    `processors_profile_log`. Без TTL они росли до сотен миллионов строк
    (text_log дошёл до 57M, asynchronous_metric_log до 209M) и создавали
    постоянные фоновые merge с memory pressure. Prometheus endpoint
    `:9363` продолжает работать — он читает текущие значения через
    `system.metrics` / `system.events` / `system.asynchronous_metrics`
    (real-time, не таблицы). Query log оставлен для диагностики SQL.

11. **One-time cleanup старых system log tables** — после отключения логов в
    config старые части всё равно оставались в persistent volume и продолжали
    background merge, из-за чего свежий dbt Silver падал с
    `MEMORY_LIMIT_EXCEEDED`. Очищены только отключённые runtime-логи:
    `text_log`, `metric_log`, `asynchronous_metric_log`, `trace_log`,
    `processors_profile_log`. Бизнес-таблицы и `query_log` не трогались.

12. **`silver_hh_vacancies` без window sort** — best-row выбирается через
    `argMax(tuple(...), tuple(quality_score, description_length, ingested_at))`
    в одной агрегации. Это сохраняет grain и снижает память по сравнению со
    старым `row_number() + LEFT JOIN`.

13. **Salary parser для HH HTML fallback** — перед regex нормализуются обычные
    пробелы, NBSP и narrow NBSP. Зарплата `350 000 ₽` больше не превращается
    в `350`; валюты сохраняются без FX-пересчёта.

**Тесты dbt:**
- staging тесты с `where: snapshot_id = (последний полный снапшот)` —
  не сканируют всю историю view
- silver: `unique_combination_of_columns(snapshot_id, vacancy_id)` через
  `dbt_utils`

**Исторические частичные снапшоты не удалены** — они в bronze как
свидетельство пройденной отладки. Silver их игнорирует через фильтр.

---

## Что дальше

### Шаг 5 — Grafana дашборды (готово)

В Grafana заведены три технических дашборда в папке `DPIB`:

- `DPIB — Overview`;
- `DPIB — ClickHouse Health` через datasource ClickHouse;
- `DPIB — Airflow Health` через Prometheus.

Шаг не включает аналитические графики и правила алертинга. Они остаются
соответственно для Superset и будущего AIOps-этапа.

**Воспроизводимость:** JSON-дашборды и YAML datasource лежат в
`config/grafana/` и provisioning выполняется при старте контейнера. Для
Airflow зафиксирован UID `prometheus`, для ClickHouse — `clickhouse-dpib`;
это исключает ручную привязку datasource после запуска. Диагностика описана в
`runbooks/grafana-provisioning-troubleshooting.md`.

### Учебный ELK — дополнительный профиль

Профиль `logging` добавляет Filebeat → Logstash → Elasticsearch → Kibana.
Сейчас он собирает Docker stdout/stderr выбранных контейнеров DPIB, включая
PostgreSQL и ClickHouse. Настроено дополнительное чтение файловых журналов
Airflow и ClickHouse; поступление каждого источника нужно проверять отдельно.
Индексы получают политику удаления через три дня после их
создания. Это локальная песочница без авторизации Elasticsearch и Kibana,
не production-конфигурация. Настройка и диагностика описаны в
`runbooks/elk-local-logging.md`.

### Шаг 6 — Superset
Профиль `viz`, подключение к ClickHouse и аналитические дашборды поверх
`dpib_gold`. До начала этапа накопить несколько полных плановых циклов
ingestion и подтвердить свежесть цепочки Bronze → Silver → Gold.

### Шаг 7 — `make demo`
One-command deploy с данными за 3-5 минут.

### Шаг 8 — AI-слой (Qdrant + RAG)
Индексация `runbooks/`, dbt-документации. Первый RAG-агент.

### Шаг 9 — AIOps-lite
Alertmanager → n8n → LLM → Telegram.

### Шаг 10 — HuggingFace коннектор
Второй источник, multi-source DWH.

### Шаг 11 — Финальный README
Диаграмма, скриншоты, описание для резюме.

---

## Стек

| Слой | Инструмент | Профиль |
|---|---|---|
| OLTP | PostgreSQL 16 | core |
| OLAP | ClickHouse 24 | core |
| Broker | Redis 7 | core |
| Metrics relay | StatsD-exporter | core |
| Orchestration | Airflow 3.x + Celery | orchestration |
| Transform | dbt 1.8 + dbt-clickhouse | (из Airflow) |
| Monitoring | Prometheus + Grafana + Alertmanager | monitoring |
| Exporters | node-exporter + cAdvisor + pg-exporter | monitoring |
| Visualization | Superset | viz (шаг 6) |
| Vector DB | Qdrant | ai (шаг 8) |

---

## Runbooks

- [`runbooks/external-api-blocked-html-fallback.md`](./runbooks/external-api-blocked-html-fallback.md)
  — обход ddos-guard через TLS impersonation + HTML fallback
- [`runbooks/elt-memory-and-sigkill-troubleshooting.md`](./runbooks/elt-memory-and-sigkill-troubleshooting.md)
  — SIGKILL и MEMORY_LIMIT_EXCEEDED в ELT-конвейере: диагностика и фиксы
- [`runbooks/data-quality-snapshot.md`](./runbooks/data-quality-snapshot.md)
  — контрольный срез качества данных перед Superset и релизами
- [`runbooks/wsl-docker-engine-selection.md`](./runbooks/wsl-docker-engine-selection.md)
  — выбор единственного Docker Engine при работе из WSL и устранение конфликтов портов
