"""Pipeline orchestration: extract -> transform(+validate) -> load, with a staging layer on disk.

Each step is a plain function so it can be reused by Airflow tasks (dags/price_pipeline_dag.py).

CLI:  python -m pipeline.run --source offline --date 2026-01-15
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from . import load as loader
from .scraper import generate_offline, scrape_web
from .transform import DataQualityError, transform, validate

log = logging.getLogger("pipeline")
DATA_DIR = loader.ROOT / "data"


def extract_step(source: str, snapshot_date: date, data_dir: Path = DATA_DIR, **kw) -> Path:
    """Land raw data, unchanged, in data/raw/<date>.csv (the 'landing zone')."""
    if source == "web":
        raw = scrape_web(max_categories=kw.get("max_categories"), max_pages=kw.get("max_pages"))
    elif source == "offline":
        raw = generate_offline(snapshot_date, n_books=kw.get("n_books", 1200))
    else:
        raise ValueError(f"unknown source {source!r}")
    path = Path(data_dir) / "raw" / f"{snapshot_date.isoformat()}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    raw.to_csv(path, index=False)
    log.info("extract: %d raw rows -> %s", len(raw), path)
    return path


def transform_step(raw_path: Path, snapshot_date: date, data_dir: Path = DATA_DIR) -> Path:
    """Clean + validate raw data, write staging CSVs and a rejected-rows file; returns the staging dir."""
    raw = pd.read_csv(raw_path)
    result = transform(raw, snapshot_date)
    staging = Path(data_dir) / "staging" / snapshot_date.isoformat()
    staging.mkdir(parents=True, exist_ok=True)
    result.dim_category.to_csv(staging / "dim_category.csv", index=False)
    result.dim_book.to_csv(staging / "dim_book.csv", index=False)
    result.fact_price.to_csv(staging / "fact_price.csv", index=False)
    result.rejected.to_csv(staging / "rejected.csv", index=False)
    (staging / "stats.json").write_text(json.dumps(result.stats, indent=2))
    log.info("transform: %s", result.stats)
    validate(result)  # raises DataQualityError -> load never runs
    return staging


def load_step(staging: Path, database_url: str | None = None) -> int:
    engine = loader.get_engine(database_url)
    loader.init_db(engine)
    n = loader.load_snapshot(
        engine,
        pd.read_csv(staging / "dim_category.csv"),
        pd.read_csv(staging / "dim_book.csv"),
        pd.read_csv(staging / "fact_price.csv"),
    )
    log.info("load: %d fact rows upserted", n)
    return n


def run_pipeline(source: str = "offline", snapshot_date: date | None = None, database_url: str | None = None,
                 data_dir: Path = DATA_DIR, **kw) -> dict:
    snapshot_date = snapshot_date or date.today()
    started = datetime.now(timezone.utc)
    engine = loader.get_engine(database_url)
    loader.init_db(engine)
    extracted = loaded = rejected = None
    try:
        raw_path = extract_step(source, snapshot_date, data_dir, **kw)
        staging = None
        try:
            staging = transform_step(raw_path, snapshot_date, data_dir)
        finally:
            stats_file = Path(data_dir) / "staging" / snapshot_date.isoformat() / "stats.json"
            if stats_file.exists():
                stats = json.loads(stats_file.read_text())
                extracted, rejected = stats["rows_extracted"], stats["rows_rejected"]
        loaded = load_step(staging, database_url)
        loader.log_run(engine, snapshot_date.isoformat(), source, started, "SUCCESS", extracted, loaded, rejected)
        return {"snapshot_date": snapshot_date.isoformat(), "extracted": extracted, "loaded": loaded, "rejected": rejected}
    except Exception as exc:
        loader.log_run(engine, snapshot_date.isoformat(), source, started, "FAILED", extracted, loaded, rejected, str(exc))
        if isinstance(exc, DataQualityError):
            log.error("data quality gate failed: %s", exc)
        raise


def main() -> None:
    p = argparse.ArgumentParser(description="Retail price intelligence ETL")
    p.add_argument("--source", choices=["offline", "web"], default="offline")
    p.add_argument("--date", type=date.fromisoformat, default=date.today())
    p.add_argument("--max-categories", type=int, default=None, help="web only: limit categories")
    p.add_argument("--max-pages", type=int, default=None, help="web only: limit pages per category")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(json.dumps(run_pipeline(args.source, args.date, max_categories=args.max_categories, max_pages=args.max_pages)))


if __name__ == "__main__":
    main()
