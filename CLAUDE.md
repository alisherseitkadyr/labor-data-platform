# Проект

Labor Market Data Platform — batch data platform по рынку труда.
Портфолио-проект для позиции Data Engineer. Оценивается не объёмом кода,
а тем, насколько он похож на production.

## Стек (не менять без обсуждения)

Python 3.12 · Parquet (pyarrow) · MinIO (S3-совместимое) · ClickHouse ·
dbt-core + dbt-clickhouse · Airflow 2.x · Elementary · Metabase ·
Docker Compose · GitHub Actions

## Источники

- trudvsem open data: https://opendata.trudvsem.ru/api/v1/vacancies — без
  авторизации, User-Agent обязателен. Ошибки приходят HTTP 200 с "status" в теле.
  Потолок выдачи 10 000 записей, offset — номер страницы.
- Курсы валют: XML-фид Нацбанка РК (nationalbank.kz), rates по дате

hh закрыт с апреля 2026, причины и альтернативы — в docs/decisions.md.

## Архитектура

Python ingest → MinIO bronze (raw Parquet, партиции dt=YYYY-MM-DD)
  → ClickHouse читает bronze через s3()
  → dbt: staging → silver → gold (всё внутри ClickHouse)
  → Metabase

Airflow оркестрирует цепочку. dbt НЕ стоит между MinIO и ClickHouse —
он живёт внутри склада.

## Инварианты (нарушение = баг)

1. Идемпотентность. Двойной запуск за одну дату даёт то же число логических
   строк, а не удвоенное.
2. Bronze неизменяем и максимально близок к источнику. Сырой JSON payload
   сохраняется целиком. Никакой бизнес-логики в ingest.
3. Ingestion metadata отделены от бизнес-полей префиксом `_`.
4. Даты партиций считаются в таймзоне источника, потому что date_modify
   приходит с +0300. Сейчас это Europe/Moscow, константа — в common/timeutils.py.
5. Конвертация валют — по курсу на дату публикации вакансии, не на сегодня.
6. Никакого SCD Type 2. История берётся из ежедневных снапшотов
   оконными функциями.
7. Никаких Kafka, Spark, Kubernetes, Redis, Elasticsearch. Это осознанное
   решение, оно защищается в README.

## Правила Python-кода

- uv для зависимостей и venv, pyproject.toml. Никаких requirements.txt
  и никакого poetry.
- Type hints обязательны. mypy --strict на пакете ingest, без ignore
  без комментария почему.
- pydantic v2 для всех ответов внешних API. Изменение схемы источника
  должно давать явную ошибку валидации, а не тихо испорченные данные.
- async только там, где он нужен для параллельных HTTP-запросов.
  Не переписывай синхронный код на async без причины.
- structlog для логов, ruff format (line-length 100), ruff check.
- pytest, моки HTTP через respx. Никаких сетевых вызовов в тестах.
- Исключения — свои типы в ingest/errors.py, не голый Exception.

## Правила работы

- Перед изменением кода — короткий план, жду подтверждения.
- Не выдумывай поля API и параметры библиотек. Если не уверен — скажи прямо
  или проверь в документации.
- Каждая фаза заканчивается работающей проверяемой командой в Makefile.
- Комментарии — только там, где неочевидно «почему». Не пересказывай код.
- Секреты только через .env, .env.example коммитится, .env — нет.