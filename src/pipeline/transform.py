"""Transform step: clean raw scraped data with Pandas, split into star-schema tables,
quarantine rejected rows with a reason, and enforce a data-quality gate."""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import date

import pandas as pd

RATING_MAP = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}
MAX_REJECT_RATE = 0.20
MAX_PRICE_GBP = 1000.0


class DataQualityError(RuntimeError):
    """Raised when a batch fails the quality gate; the load step must not run."""


@dataclass
class TransformResult:
    dim_category: pd.DataFrame
    dim_book: pd.DataFrame
    fact_price: pd.DataFrame
    rejected: pd.DataFrame
    stats: dict


def clean_text(value) -> str | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text or None


def parse_price(value) -> float:
    """'£51.77' / 'Â£51.77' / ' 51.77 ' -> 51.77 ; 'N/A' -> NaN"""
    if value is None:
        return float("nan")
    digits = re.sub(r"[^0-9.]", "", str(value))
    try:
        return float(digits)
    except ValueError:
        return float("nan")


def slugify(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def book_id_from_url(url: str) -> str:
    return hashlib.sha1(url.encode("utf-8")).hexdigest()[:12]


def transform(raw: pd.DataFrame, snapshot_date: date) -> TransformResult:
    df = raw.copy()
    df["title"] = df["title"].map(clean_text)
    df["category"] = df["category"].map(clean_text)
    df["price_gbp"] = df["price_raw"].map(parse_price)
    df["rating"] = df["rating_raw"].map(lambda v: RATING_MAP.get(clean_text(v) or "", None))
    df["in_stock"] = df["availability_raw"].map(lambda v: int("in stock" in (clean_text(v) or "").lower()))
    df["reject_reason"] = None

    def reject(mask: pd.Series, reason: str) -> None:
        df.loc[mask & df["reject_reason"].isna(), "reject_reason"] = reason

    reject(df["title"].isna() | df["category"].isna() | df["product_url"].isna(), "missing_required_field")
    reject(df["price_gbp"].isna() | (df["price_gbp"] <= 0) | (df["price_gbp"] > MAX_PRICE_GBP), "invalid_price")
    ok = df["reject_reason"].isna()
    reject(ok & df.duplicated(subset="product_url", keep="first"), "duplicate")

    rejected = df[df["reject_reason"].notna()].copy()
    good = df[df["reject_reason"].isna()].copy()
    good["book_id"] = good["product_url"].map(book_id_from_url)
    good["category_key"] = good["category"].map(slugify)
    good["snapshot_date"] = snapshot_date.isoformat()

    dim_category = (
        good[["category_key", "category"]].drop_duplicates("category_key").rename(columns={"category": "category_name"})
    ).reset_index(drop=True)
    dim_book = good[["book_id", "title", "category_key", "rating", "product_url", "snapshot_date"]].reset_index(drop=True)
    fact_price = good[["book_id", "snapshot_date", "price_gbp", "in_stock"]].reset_index(drop=True)

    stats = {
        "rows_extracted": len(raw),
        "rows_clean": len(good),
        "rows_rejected": len(rejected),
        "reject_reasons": rejected["reject_reason"].value_counts().to_dict(),
    }
    return TransformResult(dim_category, dim_book, fact_price, rejected, stats)


def validate(result: TransformResult) -> None:
    """Quality gate executed between transform and load."""
    s = result.stats
    if s["rows_extracted"] == 0:
        raise DataQualityError("extract returned 0 rows")
    rate = s["rows_rejected"] / s["rows_extracted"]
    if rate > MAX_REJECT_RATE:
        raise DataQualityError(f"reject rate {rate:.1%} exceeds {MAX_REJECT_RATE:.0%}")
    if result.fact_price.duplicated(["book_id", "snapshot_date"]).any():
        raise DataQualityError("duplicate (book_id, snapshot_date) keys in fact table")
    if not result.fact_price["price_gbp"].between(0.01, MAX_PRICE_GBP).all():
        raise DataQualityError("price out of allowed range")
