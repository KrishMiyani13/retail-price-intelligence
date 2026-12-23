"""Load step: idempotent upserts into a SQL warehouse (SQLite locally, PostgreSQL in Docker/cloud)."""
from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url

ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = ROOT / "sql"


def default_url() -> str:
    return os.getenv("DATABASE_URL", f"sqlite:///{ROOT / 'data' / 'warehouse.db'}")


@lru_cache(maxsize=8)
def _engine(url: str) -> Engine:
    if url.startswith("sqlite"):
        db = make_url(url).database
        if db and db != ":memory:":
            Path(db).parent.mkdir(parents=True, exist_ok=True)
    return create_engine(url, future=True)


def get_engine(url: str | None = None) -> Engine:
    return _engine(url or default_url())


def _run_script(engine: Engine, path: Path) -> None:
    statements = [s.strip() for s in path.read_text().split(";") if s.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.exec_driver_sql(stmt)


def init_db(engine: Engine) -> None:
    """Create tables (idempotent) and (re)create analytical views."""
    _run_script(engine, SQL_DIR / "schema.sql")
    _run_script(engine, SQL_DIR / "views.sql")


def _records(df: pd.DataFrame) -> list[dict]:
    out = []
    for row in df.to_dict("records"):
        out.append({k: (None if pd.isna(v) else (int(v) if k in {"rating", "in_stock"} else v)) for k, v in row.items()})
    return out


UPSERT_CATEGORY = text(
    """INSERT INTO dim_category (category_key, category_name) VALUES (:category_key, :category_name)
       ON CONFLICT (category_key) DO UPDATE SET category_name = excluded.category_name"""
)
UPSERT_BOOK = text(
    """INSERT INTO dim_book (book_id, title, category_key, rating, product_url, first_seen_date, last_seen_date)
       VALUES (:book_id, :title, :category_key, :rating, :product_url, :snapshot_date, :snapshot_date)
       ON CONFLICT (book_id) DO UPDATE SET
         title = excluded.title,
         category_key = excluded.category_key,
         rating = excluded.rating,
         first_seen_date = CASE WHEN excluded.first_seen_date < dim_book.first_seen_date
                                THEN excluded.first_seen_date ELSE dim_book.first_seen_date END,
         last_seen_date  = CASE WHEN excluded.last_seen_date > dim_book.last_seen_date
                                THEN excluded.last_seen_date ELSE dim_book.last_seen_date END"""
)
UPSERT_FACT = text(
    """INSERT INTO fact_price_snapshot (book_id, snapshot_date, price_gbp, in_stock)
       VALUES (:book_id, :snapshot_date, :price_gbp, :in_stock)
       ON CONFLICT (book_id, snapshot_date) DO UPDATE SET
         price_gbp = excluded.price_gbp, in_stock = excluded.in_stock"""
)


def load_snapshot(engine: Engine, dim_category: pd.DataFrame, dim_book: pd.DataFrame, fact_price: pd.DataFrame) -> int:
    """Load one snapshot in a single transaction. Re-running the same date is safe (idempotent)."""
    with engine.begin() as conn:
        conn.execute(UPSERT_CATEGORY, _records(dim_category))
        conn.execute(UPSERT_BOOK, _records(dim_book))
        conn.execute(UPSERT_FACT, _records(fact_price))
    return len(fact_price)


def log_run(engine: Engine, snapshot_date: str, source: str, started: datetime, status: str,
            extracted: int | None = None, loaded: int | None = None, rejected: int | None = None,
            error: str | None = None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """INSERT INTO pipeline_run (run_id, snapshot_date, source, rows_extracted, rows_loaded,
                       rows_rejected, status, error_message, started_at, finished_at)
                   VALUES (:run_id, :d, :src, :ex, :lo, :rej, :st, :err, :t0, :t1)"""
            ),
            {
                "run_id": str(uuid.uuid4()), "d": snapshot_date, "src": source, "ex": extracted, "lo": loaded,
                "rej": rejected, "st": status, "err": error,
                "t0": started.replace(tzinfo=None).isoformat(sep=" "),
                "t1": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(sep=" "),
            },
        )
