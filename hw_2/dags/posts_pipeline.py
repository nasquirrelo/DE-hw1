import json
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
from contextlib import closing

import psycopg2
from psycopg2.extras import Json

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context


def connect():
    return psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.environ["WAREHOUSE_PORT"],
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"]
    )


@dag(
    dag_id="posts_pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=10)
    },
    params={
        "batch_id": Param(
            "batch_001",
            type="string",
            enum=["batch_001", "batch_002", "batch_bad"]
        )
    },
    tags=["de", "hw2"]
)
def posts_pipeline():

    @task
    def init_tables():
        sql = Path(
            "/opt/airflow/sql/create_tables.sql"
        ).read_text()

        with closing(connect()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(sql)

    @task
    def extract():
        batch_id = get_current_context()["params"]["batch_id"]

        path = Path(
            f"/opt/airflow/sample_data/{batch_id}.json"
        )

        with path.open(encoding="utf-8") as file:
            records = json.load(file)

        print(f"Extracted {len(records)} records from {batch_id}")

        return {
            "batch_id": batch_id,
            "records": records
        }

    @task(retries=0)
    def validate(data):
        records = data["records"]

        if not isinstance(records, list) or not records:
            raise ValueError("Empty or invalid batch")

        ids = set()

        for record in records:
            for field in ["id", "userId"]:
                value = record.get(field)

                if type(value) is not int or value <= 0:
                    raise ValueError(f"Invalid {field}")

            for field in ["title", "body"]:
                value = record.get(field)

                if not isinstance(value, str) or not value.strip():
                    raise ValueError(f"Missing or empty {field}")

            if record["id"] in ids:
                raise ValueError(
                    f"Duplicate id: {record['id']}"
                )

            ids.add(record["id"])

        print(f"Data quality checks passed: {len(records)} records")

        return data

    @task
    def load_raw(data):
        batch_id = data["batch_id"]
        records = data["records"]

        with closing(connect()) as conn, conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO raw.posts (
                        batch_id, post_id, payload
                    )
                    VALUES (%s, %s, %s)
                    ON CONFLICT (batch_id, post_id)
                    DO NOTHING
                    """,
                    [
                        (batch_id, record["id"], Json(record))
                        for record in records
                    ]
                )

                print(f"New RAW rows: {cur.rowcount}")

                cur.execute(
                    """
                    SELECT post_id, payload
                    FROM raw.posts
                    WHERE batch_id = %s
                    """,
                    (batch_id,)
                )

                stored = dict(cur.fetchall())
                expected = {
                    record["id"]: record for record in records
                }

                if stored != expected:
                    raise ValueError(
                        "Existing batch differs from input"
                    )

        return {
            "batch_id": batch_id,
            "row_count": len(records)
        }

    @task
    def transform_to_ods(data):
        batch_id = data["batch_id"]

        with closing(connect()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ods.posts (
                        id, user_id, title, body,
                        source_batch_id
                    )
                    SELECT
                        post_id,
                        (payload->>'userId')::INTEGER,
                        TRIM(payload->>'title'),
                        TRIM(payload->>'body'),
                        batch_id
                    FROM raw.posts
                    WHERE batch_id = %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (batch_id,)
                )

                print(f"New ODS rows: {cur.rowcount}")

                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM ods.posts
                    WHERE source_batch_id = %s
                    """,
                    (batch_id,)
                )

                count = cur.fetchone()[0]

                if count != data["row_count"]:
                    raise ValueError(
                        "ODS row count does not match batch"
                    )

                cur.execute(
                    """
                    INSERT INTO etl.processed_batches (
                        batch_id, row_count
                    )
                    VALUES (%s, %s)
                    ON CONFLICT (batch_id) DO NOTHING
                    """,
                    (batch_id, count)
                )

                print(f"Batch {batch_id} processed: {count} rows")

    init = init_tables()
    extracted = extract()
    validated = validate(extracted)
    loaded = load_raw(validated)
    transform_to_ods(loaded)

    init >> extracted


posts_pipeline()
