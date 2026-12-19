# ДЗ2. Проектирование хранилища и оркестрация пайплайна

## Цель работы

Развитие ETL-пайплайна из ДЗ1 с использованием Apache Airflow,
многослойного хранилища PostgreSQL, инкрементальной загрузки
и автоматических проверок качества данных.

## Связь с ДЗ1

Предыдущее решение:
https://github.com/nasquirrelo/DE-hw1

В ДЗ1 данные извлекались из REST API JSONPlaceholder
и загружались в PostgreSQL.

В ДЗ2 сохранены источник данных и СУБД, добавлены
оркестрация в Airflow, слой ODS, пакетная загрузка,
хранение прогресса и проверки качества.

## Источник данных

JSONPlaceholder REST API:
https://jsonplaceholder.typicode.com/posts

Источник содержит 100 публикаций.

Для воспроизводимости ответ API сохранен в двух пакетах:

- batch_001.json: публикации с ID 1-50;
- batch_002.json: публикации с ID 51-100.

Файл batch_bad.json содержит намеренно некорректную
запись для проверки качества данных.

Подготовка исходных пакетов реализована в
src/prepare_data.py. Для демонстрации DAG используются
зафиксированные JSON-файлы.

## Стек технологий

- Python
- Apache Airflow 2.10.5
- PostgreSQL 15.10
- psycopg2
- Docker Compose

Зависимости Python предоставляются Docker-образом Airflow.

## Архитектура

```mermaid
flowchart TD
    A[JSONPlaceholder API] --> B[JSON batches]
    B --> C[Extract]
    C --> D[Validate]
    D --> E[RAW]
    E --> F[Transform]
    F --> G[ODS]
    F --> H[Processed batches]
```

## Слои хранилища

### RAW: raw.posts

Назначение: хранение исходных публикаций без изменения
содержимого JSON.

Гранулярность: одна публикация в рамках одного пакета.

| Поле | Тип | Назначение |
|---|---|---|
| batch_id | TEXT | Идентификатор пакета |
| post_id | INTEGER | Идентификатор публикации |
| payload | JSONB | Исходная запись |
| loaded_at | TIMESTAMPTZ | Время загрузки |

Первичный ключ: (batch_id, post_id).

Правило обновления: добавление новых записей.
Повторная вставка существующего ключа игнорируется.

### ODS: ods.posts

Назначение: хранение очищенных и типизированных публикаций.

Гранулярность: одна строка на публикацию.

| Поле | Тип | Назначение |
|---|---|---|
| id | INTEGER | Идентификатор публикации |
| user_id | INTEGER | Идентификатор пользователя |
| title | TEXT | Заголовок |
| body | TEXT | Текст публикации |
| source_batch_id | TEXT | Исходный пакет |

Первичный ключ: id.

При преобразовании извлекаются поля из JSON,
идентификатор пользователя приводится к INTEGER,
из текстовых полей удаляются лишние пробелы.

ODS пополняется новыми публикациями без полной
перезагрузки таблицы.

### Служебная таблица: etl.processed_batches

| Поле | Тип | Назначение |
|---|---|---|
| batch_id | TEXT | Первичный ключ |
| row_count | INTEGER | Количество обработанных записей |
| processed_at | TIMESTAMPTZ | Время успешной обработки |

Пакет регистрируется после успешного преобразования
данных в ODS в рамках одной транзакции.

## Airflow DAG

DAG: posts_pipeline

Последовательность задач:

1. init_tables — создание схем и таблиц.
2. extract — чтение выбранного пакета.
3. validate — проверка качества данных.
4. load_raw — загрузка в RAW.
5. transform_to_ods — преобразование в ODS
   и регистрация обработанного пакета.

Используется TaskFlow API. DAG запускается вручную,
пакет передается через параметр batch_id.

Для технических ошибок предусмотрена одна повторная
попытка с задержкой 10 секунд.
Ошибки качества данных не повторяются автоматически.

## Инкрементальная загрузка

Используется пакетная append-only модель.

Граница отбора данных задается параметром batch_id.
После первоначальной загрузки обрабатываются только
записи выбранного пакета.

Прогресс сохраняется в etl.processed_batches.
Первичные ключи и ON CONFLICT DO NOTHING предотвращают
дублирование записей.

Повтор пакета безопасен. Если содержимое ранее
загруженного пакета изменилось, проверка RAW
завершится ошибкой.

Пакеты содержат непересекающиеся идентификаторы.
Поскольку используется статическая выборка
JSONPlaceholder, обновления и удаления существующих
публикаций не моделируются.

Новые пакеты могут поступать не по порядку:
загрузка не зависит от максимального ID.
Для запоздавшего пакета необходимо явно передать его
batch_id.

## Запуск

Выполнить из каталога hw_2:

```bash
cp .env.example .env
docker compose up -d
```

Открыть http://localhost:8080.

Пароль пользователя admin:

```bash
docker compose exec airflow \
  cat /opt/airflow/standalone_admin_password.txt
```

Активировать DAG:

```bash
docker compose exec airflow \
  airflow dags unpause posts_pipeline
```

Первый запуск:

```bash
docker compose exec airflow airflow dags trigger posts_pipeline \
  --conf '{"batch_id":"batch_001"}'
```

Дождаться успешного завершения в интерфейсе Airflow.

Второй запуск:

```bash
docker compose exec airflow airflow dags trigger posts_pipeline \
  --conf '{"batch_id":"batch_002"}'
```

Дождаться успешного завершения.

Повтор первого пакета:

```bash
docker compose exec airflow airflow dags trigger posts_pipeline \
  --conf '{"batch_id":"batch_001"}'
```

После каждого запуска проверить результат:

```bash
docker compose exec -T postgres \
  psql -U student -d warehouse < sql/check_results.sql
```

Просмотр данных RAW:

```bash
docker compose exec postgres \
  psql -U student -d warehouse \
  -c "SELECT * FROM raw.posts LIMIT 5;"
```

Просмотр данных ODS:

```bash
docker compose exec postgres \
  psql -U student -d warehouse \
  -c "SELECT * FROM ods.posts LIMIT 5;"
```

## Результаты экспериментов

| Запуск | RAW | ODS | Уникальных ключей ODS | Пакетов |
|---|---:|---:|---:|---:|
| batch_001 | 50 | 50 | 50 | 1 |
| batch_002 | 100 | 100 | 100 | 2 |
| Повтор batch_001 | 100 | 100 | 100 | 2 |

Повторная обработка не создала дополнительных строк
и не изменила зарегистрированный прогресс.

Подтверждения:

- [Первый запуск](evidence/01_first_run.txt)
- [Второй запуск](evidence/02_second_run.txt)
- [Повторная загрузка](evidence/03_repeat_run.txt)
- [Логи успешных запусков](evidence/06_success_logs.txt)

## Проверки качества данных

В задаче validate реализованы следующие проверки:

- уникальность идентификаторов публикаций;
- обязательность и непустота title и body;
- положительные целочисленные id и userId;
- непустой входной пакет.

Для проверки реакции на ошибку создан batch_bad.json,
содержащий запись с title = null.

Запуск:

```bash
docker compose exec airflow airflow dags trigger posts_pipeline \
  --conf '{"batch_id":"batch_bad"}'
```

Задача validate завершается со статусом failed.
Последующие задачи не выполняются.

Подтверждения:

- [Лог ошибки](evidence/04_quality_failure.txt)
- [Состояние базы после ошибки](evidence/05_after_failure.txt)

## Ограничения

Airflow развернут в режиме standalone с SequentialExecutor
и SQLite для служебных метаданных. Эта конфигурация
предназначена для локального учебного проекта.

Данные хранилища сохраняются в PostgreSQL.

SCD2 и dbt не реализованы.

## Остановка

```bash
docker compose down
```

Данные сохраняются в Docker volumes.
