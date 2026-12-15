import hashlib
import json
import logging
import re
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.hooks.base import BaseHook
from airflow.operators.python import get_current_context

SAMPLE_DATA = Path(__file__).resolve().parents[1] / "sample_data"
log = logging.getLogger(__name__)


@contextmanager
def warehouse_cursor():
    config = BaseHook.get_connection("earthquake_warehouse")
    connection = psycopg2.connect(
        host=config.host, port=config.port, dbname=config.schema,
        user=config.login, password=config.password, connect_timeout=5,
    )
    try:
        with connection, connection.cursor() as cursor:
            yield cursor
    finally:
        connection.close()


@dag(
    dag_id="usgs_earthquakes",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10)},
    tags=["hw2", "usgs"],
)
def usgs_earthquakes():
    @task
    def extract() -> str:
        config = get_current_context()["dag_run"].conf or {}
        batch_id = config.get("batch_id", "batch_001")
        if not isinstance(batch_id, str) or not re.fullmatch(r"batch_[a-z0-9_]+", batch_id):
            raise AirflowFailException("Ожидается batch_id формата batch_001 или batch_invalid.")

        path = SAMPLE_DATA / f"{batch_id}.json"
        try:
            content = path.read_bytes()
            payload = json.loads(content)
        except (FileNotFoundError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise AirflowFailException(f"Не удалось прочитать пакет {batch_id}: {error}") from error

        if (
            not isinstance(payload, dict)
            or payload.get("type") != "FeatureCollection"
            or not isinstance(payload.get("features"), list)
        ):
            raise AirflowFailException(f"Пакет {batch_id} должен быть GeoJSON FeatureCollection.")

        digest = hashlib.sha256(content).hexdigest()
        with warehouse_cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO stg.usgs_batches (batch_id, sha256, payload)
                VALUES (%s, %s, %s::jsonb)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                (batch_id, digest, content.decode("utf-8")),
            )
            inserted = cursor.rowcount == 1
            cursor.execute("SELECT sha256 FROM stg.usgs_batches WHERE batch_id = %s", (batch_id,))
            if cursor.fetchone()[0] != digest:
                raise AirflowFailException(f"Содержимое уже сохранённого пакета {batch_id} изменилось.")

        log.info("STG batch=%s features=%s inserted=%s sha256=%s",
                 batch_id, len(payload["features"]), inserted, digest)
        return batch_id

    @task(retries=0)
    def validate(batch_id: str) -> str:
        with warehouse_cursor() as cursor:
            cursor.execute("SELECT * FROM stg.check_batch(%s)", (batch_id,))
            features, invalid, duplicates = cursor.fetchone()

        log.info("DQ batch=%s features=%s invalid_features=%s duplicate_revisions=%s",
                 batch_id, features, invalid, duplicates)
        if not features or invalid or duplicates:
            raise AirflowFailException(
                f"Пакет {batch_id} отклонён: features={features}, "
                f"invalid_features={invalid}, duplicate_revisions={duplicates}"
            )
        return batch_id

    @task
    def merge_ods(batch_id: str) -> None:
        with warehouse_cursor() as cursor:
            cursor.execute("SELECT * FROM ods.apply_batch(%s)", (batch_id,))
            revisions, events, replay = cursor.fetchone()
        log.info("ODS batch=%s revisions_added=%s events_rebuilt=%s replay=%s",
                 batch_id, revisions, events, replay)

    @task
    def refresh_mart() -> None:
        with warehouse_cursor() as cursor:
            cursor.execute("SELECT dm.refresh_daily()")
            days = cursor.fetchone()[0]
            cursor.execute("SELECT dm.check_daily()")
            cursor.execute("SELECT count(*), coalesce(sum(events), 0) FROM dm.daily")
            groups, events = cursor.fetchone()
        log.info("DM days_refreshed=%s groups=%s events=%s checks=OK", days, groups, events)

    merge_ods(validate(extract())) >> refresh_mart()


usgs_earthquakes()
