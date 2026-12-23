"""FastAPI service exposing the warehouse. Run: uvicorn api.main:app --reload --app-dir src"""
from __future__ import annotations

from collections.abc import Iterator
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipeline.load import get_engine

app = FastAPI(title="Retail Price Intelligence API", version="1.0.0")


def get_conn() -> Iterator[Connection]:
    with get_engine().connect() as conn:
        yield conn


class Book(BaseModel):
    book_id: str
    title: str
    category_name: str
    rating: int | None
    price_gbp: float
    in_stock: bool


class PricePoint(BaseModel):
    snapshot_date: str
    price_gbp: float
    pct_change: float | None


class CategorySummary(BaseModel):
    category_name: str
    books: int
    avg_price_gbp: float
    min_price_gbp: float
    max_price_gbp: float
    avg_rating: float | None
    in_stock_books: int


class PriceDrop(BaseModel):
    book_id: str
    title: str
    category_name: str
    prev_price_gbp: float
    price_gbp: float
    pct_change: float


@app.get("/health")
def health(conn: Connection = Depends(get_conn)) -> dict:
    last = conn.execute(text("SELECT MAX(snapshot_date) FROM fact_price_snapshot")).scalar()
    return {"status": "ok", "latest_snapshot": str(last) if last else None}


SORTS = {"price_asc": "f.price_gbp ASC", "price_desc": "f.price_gbp DESC", "rating_desc": "b.rating DESC, f.price_gbp ASC"}


@app.get("/books", response_model=list[Book])
def list_books(
    category: str | None = Query(None, description="category name, e.g. Travel"),
    min_price: float | None = Query(None, ge=0),
    max_price: float | None = Query(None, ge=0),
    in_stock: bool | None = None,
    sort: Literal["price_asc", "price_desc", "rating_desc"] = "price_asc",
    limit: int = Query(20, ge=1, le=200),
    offset: int = Query(0, ge=0),
    conn: Connection = Depends(get_conn),
):
    sql = f"""
        SELECT b.book_id, b.title, c.category_name, b.rating, f.price_gbp, f.in_stock
        FROM fact_price_snapshot f
        JOIN dim_book b ON b.book_id = f.book_id
        JOIN dim_category c ON c.category_key = b.category_key
        WHERE f.snapshot_date = (SELECT MAX(snapshot_date) FROM fact_price_snapshot)
          AND (:category IS NULL OR c.category_name = :category)
          AND (:min_price IS NULL OR f.price_gbp >= :min_price)
          AND (:max_price IS NULL OR f.price_gbp <= :max_price)
          AND (:in_stock IS NULL OR f.in_stock = :in_stock)
        ORDER BY {SORTS[sort]}, b.book_id
        LIMIT :limit OFFSET :offset"""
    rows = conn.execute(
        text(sql),
        {"category": category, "min_price": min_price, "max_price": max_price,
         "in_stock": None if in_stock is None else int(in_stock), "limit": limit, "offset": offset},
    ).mappings().all()
    return [Book(**{**r, "in_stock": bool(r["in_stock"]), "price_gbp": float(r["price_gbp"])}) for r in rows]


@app.get("/books/{book_id}/price-history", response_model=list[PricePoint])
def price_history(book_id: str, conn: Connection = Depends(get_conn)):
    rows = conn.execute(
        text("SELECT snapshot_date, price_gbp, pct_change FROM v_price_history WHERE book_id = :b ORDER BY snapshot_date"),
        {"b": book_id},
    ).mappings().all()
    if not rows:
        raise HTTPException(status_code=404, detail=f"book {book_id!r} not found")
    return [PricePoint(snapshot_date=str(r["snapshot_date"]), price_gbp=float(r["price_gbp"]),
                       pct_change=None if r["pct_change"] is None else float(r["pct_change"])) for r in rows]


@app.get("/categories/summary", response_model=list[CategorySummary])
def categories_summary(conn: Connection = Depends(get_conn)):
    rows = conn.execute(text("SELECT * FROM v_category_summary ORDER BY books DESC, category_name")).mappings().all()
    return [CategorySummary(**{k: (float(v) if k.endswith("_gbp") or k == "avg_rating" else v) for k, v in r.items()}) for r in rows]


@app.get("/analytics/price-drops", response_model=list[PriceDrop])
def price_drops(limit: int = Query(10, ge=1, le=100), conn: Connection = Depends(get_conn)):
    rows = conn.execute(
        text("""SELECT book_id, title, category_name, prev_price_gbp, price_gbp, pct_change
                FROM v_price_drops ORDER BY pct_change ASC LIMIT :limit"""),
        {"limit": limit},
    ).mappings().all()
    return [PriceDrop(**{k: (float(v) if k in {"prev_price_gbp", "price_gbp", "pct_change"} else v) for k, v in r.items()}) for r in rows]
