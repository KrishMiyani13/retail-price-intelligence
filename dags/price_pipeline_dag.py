"""Airflow DAG: daily price snapshot (extract >> transform/validate >> load).

Reuses the same step functions as the CLI. Data moves between tasks through files
(landing + staging zones), not XCom, so tasks stay small and re-runnable.
Place this file in your Airflow `dags/` folder with `src/` on PYTHONPATH.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

DEFAULT_ARGS = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)}


@dag(
    dag_id="retail_price_snapshot",
    schedule="0 2 * * *",  # every day at 02:00
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "scraping", "sql"],
)
def retail_price_snapshot():
    @task
    def extract(ds: str | None = None) -> str:
        from pipeline.run import extract_step

        return str(extract_step("web", date.fromisoformat(ds), max_categories=None))

    @task
    def transform_and_validate(raw_path: str, ds: str | None = None) -> str:
        from pipeline.run import transform_step

        # raises DataQualityError on a bad batch -> task fails, load is skipped, alert fires
        return str(transform_step(Path(raw_path), date.fromisoformat(ds)))

    @task
    def load(staging: str) -> int:
        from pipeline.run import load_step

        return load_step(Path(staging))

    load(transform_and_validate(extract()))


retail_price_snapshot()
