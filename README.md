# Data pipeline на Airflow: положение МКС → PostgreSQL

Домашнее задание: по расписанию забирать данные из публичного API и складывать их в БД.

## Что развёрнуто

- **Виртуальная машина в Yandex Cloud** (Ubuntu 26.04).
- **Apache Airflow 2.10.5** — в Docker на этой машине, интерфейс на порту 8080.
- **PostgreSQL 16** с базой `analytics` — в Docker на той же машине (не managed-сервис: сделано так ради экономии; Airflow обращается к базе по внутренней сети Docker, наружу порт не открыт).
- Подключение к базе заведено в интерфейсе Airflow: Admin → Connections, id `analytics_pg`.

## Источник данных

`http://api.open-notify.org/iss-now.json` — положение Международной космической станции на текущий момент: время, широта, долгота.

## Файлы

| Файл | Что это |
|---|---|
| [`dags/iss_position.py`](dags/iss_position.py) | DAG |
| [`schema.sql`](schema.sql) | таблица `iss_position` в БД `analytics` |
| [`results.txt`](results.txt) | данные в таблице и список запусков DAG-а |

## DAG

Расписание — каждые 30 минут (`*/30 * * * *`). Три задачи на `PythonOperator`:

```
fetch_iss  →  parse_iss  →  load_iss
```

1. `fetch_iss` — GET-запрос в API через `requests`;
2. `parse_iss` — достаёт из ответа время и координаты;
3. `load_iss` — `INSERT` в таблицу через `PostgresHook`.
