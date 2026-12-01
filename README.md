# ДЗ-1. Введение в Data Engineering

## Описание проекта

ETL-пайплайн для извлечения данных из публичного REST API,
их преобразования и загрузки в PostgreSQL.

## 1. Источник данных

- Название: JSONPlaceholder.
- Тип: REST API.
- Endpoint: https://jsonplaceholder.typicode.com/posts
- Данные: тестовые публикации пользователей.
- Объём: 100 записей.

Источник выбран, поскольку он предоставляет структурированные
данные через HTTP API, поддерживает пагинацию и не требует
авторизации.

### Схема исходных данных

| Поле | Тип | Описание |
|---|---|---|
| id | integer | Идентификатор публикации |
| userId | integer | Идентификатор пользователя |
| title | string | Заголовок публикации |
| body | string | Текст публикации |

Пример ответа API (сокращённый текст):

```json
{
  "userId": 1,
  "id": 1,
  "title": "sunt aut facere repellat provident occaecati",
  "body": "quia et suscipit"
}
```

## 2. Целевая база данных

PostgreSQL 15.10, схема `raw`, таблица `posts`.

| Поле | Тип | Ограничения |
|---|---|---|
| id | INTEGER | PRIMARY KEY |
| user_id | INTEGER | NOT NULL |
| title | TEXT | NOT NULL |
| body | TEXT | NOT NULL |

Схема и таблица автоматически создаются при первом
запуске контейнера с помощью `init/init.sql`.

Для персистентности используется Docker volume.
Доступ к БД ограничен интерфейсом localhost.
Параметры подключения хранятся в `.env`.

## 3. Архитектура пайплайна

```mermaid
flowchart TD
    A["JSONPlaceholder REST API"]
    B["Extract: requests, пагинация"]
    C["Transform: pandas"]
    D["Load: psycopg2"]
    E["PostgreSQL: raw.posts"]
    F["Проверка результата"]

    A --> B --> C --> D --> E --> F
```

### Extract

Получение данных из REST API постранично,
по 20 записей за запрос.

Предусмотрены проверка HTTP-статуса, таймаут,
проверка формата ответа и обработка ошибок.

### Transform

- Переименование `userId` в `user_id`.
- Приведение типов данных.
- Удаление пропусков.
- Проверка положительности идентификаторов.
- Очистка текстовых полей.
- Удаление дубликатов по идентификатору.

### Load

Пакетная вставка данных в PostgreSQL
с помощью `psycopg2.extras.execute_values`.

Идемпотентность обеспечивается первичным ключом
и конструкцией `ON CONFLICT (id) DO NOTHING`.

При ошибке загрузки транзакция откатывается.

На всех основных этапах используется логирование.

## 4. Инструкция по запуску

### Требования

- Python 3.10–3.13
- Docker
- Docker Compose
- Git

### Клонирование репозитория

```bash
git clone https://github.com/nasquirrelo/DE-hw1.git
cd DE-hw1
```


### Настройка окружения

```bash
cp .env.example .env
```

При необходимости измените параметры в `.env`.

### Запуск PostgreSQL

```bash
docker compose up -d
docker compose ps
```

Дождитесь статуса `healthy`.

### Установка Python-зависимостей

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Выполнение ETL

```bash
python -m jupyter nbconvert \
  --to notebook \
  --execute \
  --inplace \
  --ExecutePreprocessor.timeout=120 \
  notebooks/etl.ipynb
```

Также ноутбук можно открыть в JupyterLab:

```bash
jupyter lab
```

### Проверка результата

```bash
docker compose exec -T postgres psql \
  -U de_user -d de_db \
  -c "SELECT COUNT(*) FROM raw.posts;"
```

### Остановка инфраструктуры

```bash
docker compose down
```

Данные сохраняются в Docker volume.

## 5. Результаты выполнения

Первый запуск пайплайна успешно завершён.
В целевую таблицу загружено 100 записей.

Результат SQL-запроса:

```text
 count
-------
   100
(1 row)
```

Результаты выполнения ячеек сохранены
в `notebooks/etl.ipynb`.

## 6. Что можно улучшить

- Добавить автоматические повторные запросы при временных
  ошибках API с экспоненциальной задержкой.
- Реализовать обновление существующих записей через UPSERT.
- Добавить автоматизированные тесты качества данных.
- Настроить регулярный запуск пайплайна через Apache Airflow.
- Добавить мониторинг времени выполнения и количества ошибок.

## 7. Вывод последней ячейки ноутбука

```text
Всего записей в PostgreSQL: 100
Уникальных идентификаторов: 100
Дубликатов нет
   id  user_id                                              title  \
0   1        1  sunt aut facere repellat provident occaecati e...   
1   2        1                                       qui est esse   
2   3        1  ea molestias quasi exercitationem repellat qui...   
3   4        1                               eum et est occaecati   
4   5        1                                 nesciunt quas odio   

                                                body  
0  quia et suscipit\nsuscipit recusandae consequu...  
1  est rerum tempore vitae\nsequi sint nihil repr...  
2  et iusto sed quo iure\nvoluptatem occaecati om...  
3  ullam et saepe reiciendis voluptatem adipisci\...  
4  repudiandae veniam quaerat sunt sed\nalias aut...  

```
### Скриншот результата выполнения ETL
<img width="1333" height="430" alt="image" src="https://github.com/user-attachments/assets/855c1234-622f-4783-8451-d1b6fe6adece" />
