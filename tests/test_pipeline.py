from datetime import date, timedelta

import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from pipeline.load import get_engine
from pipeline.run import run_pipeline
from pipeline.scraper import generate_offline, parse_categories, parse_listing
from pipeline.transform import DataQualityError, parse_price, transform, validate

LISTING_HTML = """
<html><body>
<div class="side_categories"><ul><li><a href="index.html">Books</a><ul>
  <li><a href="catalogue/category/books/travel_2/index.html"> Travel </a></li>
</ul></li></ul></div>
<article class="product_pod">
  <h3><a href="a-light-in-the-attic_1000/index.html" title="A Light in the Attic">A Light in ...</a></h3>
  <p class="star-rating Three"></p>
  <p class="price_color">£51.77</p>
  <p class="instock availability"> In stock </p>
</article>
<ul class="pager"><li class="next"><a href="page-2.html">next</a></li></ul>
</body></html>"""


def test_parse_listing_extracts_fields_and_next_link():
    rows, nxt = parse_listing(LISTING_HTML, "https://books.toscrape.com/catalogue/page-1.html", "Travel")
    assert rows == [{
        "title": "A Light in the Attic", "category": "Travel", "price_raw": "£51.77", "rating_raw": "Three",
        "availability_raw": "In stock",
        "product_url": "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html",
    }]
    assert nxt == "https://books.toscrape.com/catalogue/page-2.html"


def test_parse_categories_skips_root():
    cats = parse_categories(LISTING_HTML)
    assert cats == [("Travel", "https://books.toscrape.com/catalogue/category/books/travel_2/index.html")]


@pytest.mark.parametrize("raw,expected", [("£51.77", 51.77), ("Â£12.30", 12.30), (" 7 ", 7.0)])
def test_parse_price(raw, expected):
    assert parse_price(raw) == expected


def test_parse_price_invalid_is_nan():
    assert pd.isna(parse_price("N/A")) and pd.isna(parse_price(None))


def test_transform_cleans_and_quarantines():
    raw = generate_offline(date(2026, 1, 10), n_books=500)
    res = transform(raw, date(2026, 1, 10))
    assert res.stats["rows_extracted"] == len(raw)
    assert res.stats["rows_clean"] + res.stats["rows_rejected"] == len(raw)
    assert set(res.rejected["reject_reason"]) <= {"missing_required_field", "invalid_price", "duplicate"}
    assert res.fact_price["price_gbp"].between(0.01, 1000).all()
    assert not res.fact_price.duplicated(["book_id", "snapshot_date"]).any()
    assert not res.dim_book["title"].str.startswith(" ").any()  # whitespace cleaned
    validate(res)


def test_quality_gate_blocks_bad_batch():
    raw = generate_offline(date(2026, 1, 10), n_books=100)
    raw["price_raw"] = "N/A"
    with pytest.raises(DataQualityError):
        validate(transform(raw, date(2026, 1, 10)))


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("wh")
    url = f"sqlite:///{tmp / 'wh.db'}"
    start = date(2026, 1, 10)
    for i in range(4):
        run_pipeline("offline", start + timedelta(days=i), database_url=url, data_dir=tmp, n_books=300)
    return url, tmp, start


def test_pipeline_is_idempotent(warehouse):
    url, tmp, start = warehouse
    eng = get_engine(url)
    before = eng.connect().execute(text("SELECT COUNT(*) FROM fact_price_snapshot")).scalar()
    run_pipeline("offline", start, database_url=url, data_dir=tmp, n_books=300)  # re-run same day
    after = eng.connect().execute(text("SELECT COUNT(*) FROM fact_price_snapshot")).scalar()
    assert before == after
    runs = eng.connect().execute(text("SELECT COUNT(*) FROM pipeline_run WHERE status='SUCCESS'")).scalar()
    assert runs == 5


def test_api_endpoints(warehouse, monkeypatch):
    url, _, _ = warehouse
    monkeypatch.setenv("DATABASE_URL", url)
    from api.main import app

    client = TestClient(app)
    assert client.get("/health").json()["latest_snapshot"] == "2026-01-13"

    books = client.get("/books", params={"limit": 5, "sort": "price_desc"}).json()
    assert len(books) == 5 and books[0]["price_gbp"] >= books[-1]["price_gbp"]

    hist = client.get(f"/books/{books[0]['book_id']}/price-history").json()
    assert len(hist) == 4 and hist[0]["pct_change"] is None

    assert client.get("/books/doesnotexist/price-history").status_code == 404
    assert client.get("/books", params={"limit": 0}).status_code == 422

    cats = client.get("/categories/summary").json()
    assert cats and {"avg_price_gbp", "books"} <= set(cats[0])

    drops = client.get("/analytics/price-drops", params={"limit": 3}).json()
    assert all(d["pct_change"] < 0 for d in drops)
