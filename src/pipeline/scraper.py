"""Extract step: scrape books.toscrape.com (a site built for scraping practice)
or generate a realistic, deliberately messy offline dataset with the same shape.

Raw columns: title, category, price_raw, rating_raw, availability_raw, product_url
"""
from __future__ import annotations

import logging
import time
from datetime import date
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests
from bs4 import BeautifulSoup

log = logging.getLogger(__name__)

BASE_URL = "https://books.toscrape.com/"
HEADERS = {"User-Agent": "portfolio-etl-bot/1.0 (educational project)"}
RAW_COLUMNS = ["title", "category", "price_raw", "rating_raw", "availability_raw", "product_url"]


# ---------------------------------------------------------------- web scraping
def _get(session: requests.Session, url: str, retries: int = 3, backoff: float = 1.5) -> str:
    """GET with retries and exponential backoff."""
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, headers=HEADERS, timeout=15)
            resp.raise_for_status()
            resp.encoding = "utf-8"
            return resp.text
        except requests.RequestException as exc:
            log.warning("GET %s failed (attempt %d/%d): %s", url, attempt, retries, exc)
            if attempt == retries:
                raise
            time.sleep(backoff**attempt)
    raise RuntimeError("unreachable")


def parse_categories(html: str, base_url: str = BASE_URL) -> list[tuple[str, str]]:
    """Return [(category_name, absolute_url)] from the sidebar, skipping the root 'Books' link."""
    soup = BeautifulSoup(html, "lxml")
    links = soup.select("div.side_categories ul li ul li a")
    return [(a.get_text(strip=True), urljoin(base_url, a["href"])) for a in links]


def parse_listing(html: str, page_url: str, category: str) -> tuple[list[dict], str | None]:
    """Parse one listing page. Returns (rows, next_page_url or None)."""
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for pod in soup.select("article.product_pod"):
        link = pod.select_one("h3 a")
        rating_p = pod.select_one("p.star-rating")
        rating_classes = [c for c in (rating_p.get("class") or []) if c != "star-rating"] if rating_p else []
        avail = pod.select_one("p.availability")
        price = pod.select_one("p.price_color")
        rows.append(
            {
                "title": link.get("title") if link else None,
                "category": category,
                "price_raw": price.get_text(strip=True) if price else None,
                "rating_raw": rating_classes[0] if rating_classes else None,
                "availability_raw": avail.get_text(strip=True) if avail else None,
                "product_url": urljoin(page_url, link["href"]) if link else None,
            }
        )
    nxt = soup.select_one("li.next a")
    return rows, (urljoin(page_url, nxt["href"]) if nxt else None)


def scrape_web(max_categories: int | None = None, max_pages: int | None = None, delay: float = 0.5) -> pd.DataFrame:
    """Scrape categories and their paginated listings politely (delay between requests)."""
    all_rows: list[dict] = []
    with requests.Session() as session:
        home = _get(session, BASE_URL)
        categories = parse_categories(home)[:max_categories]
        for name, url in categories:
            page_url, pages = url, 0
            while page_url and (max_pages is None or pages < max_pages):
                rows, page_url = parse_listing(_get(session, page_url), page_url, name)
                all_rows.extend(rows)
                pages += 1
                time.sleep(delay)
            log.info("scraped category %-22s total rows so far: %d", name, len(all_rows))
    return pd.DataFrame(all_rows, columns=RAW_COLUMNS)


# ------------------------------------------------------- offline synthetic data
CATEGORIES = [
    "Travel", "Mystery", "Historical Fiction", "Sequential Art", "Classics", "Philosophy",
    "Romance", "Womens Fiction", "Fiction", "Childrens", "Religion", "Nonfiction", "Music",
    "Science Fiction", "Sports and Games", "Fantasy", "Young Adult", "Science", "Poetry", "Art",
]
_ADJ = ["Silent", "Hidden", "Last", "Golden", "Broken", "Midnight", "Forgotten", "Electric", "Hollow", "Crimson"]
_NOUN = ["Garden", "River", "Empire", "Letters", "Harbor", "Machine", "Orchard", "Compass", "Archive", "Season"]
_RATING_WORDS = ["One", "Two", "Three", "Four", "Five"]


def generate_offline(snapshot_date: date, n_books: int = 1200, seed: int = 42) -> pd.DataFrame:
    """Deterministic catalogue whose prices drift by date, with realistic data-quality problems
    (mojibake currency symbols, 'N/A' prices, missing titles/ratings, padded text, duplicate rows)."""
    rng = np.random.default_rng(seed)  # static catalogue attributes
    base = rng.uniform(10, 60, n_books)
    phase = rng.uniform(0, 2 * np.pi, n_books)
    amp = rng.uniform(0.0, 0.12, n_books)
    cats = rng.choice(CATEGORIES, n_books)
    ratings = rng.integers(1, 6, n_books)
    a, b = rng.choice(_ADJ, n_books), rng.choice(_NOUN, n_books)
    titles = [f"{x} {y} Vol {i}" for i, (x, y) in enumerate(zip(a, b))]

    day = snapshot_date.toordinal()
    drng = np.random.default_rng(seed * 1_000_003 + day)  # per-day randomness
    price = base * (1 + amp * np.sin(day / 5 + phase))
    price = np.where(drng.random(n_books) < 0.03, price * 0.8, price).round(2)  # random promotions
    in_stock = drng.random(n_books) > 0.08

    df = pd.DataFrame(
        {
            "title": titles,
            "category": cats,
            "price_raw": [f"£{p:.2f}" for p in price],
            "rating_raw": [_RATING_WORDS[r - 1] for r in ratings],
            "availability_raw": np.where(in_stock, "In stock", "Out of stock"),
            "product_url": [f"https://books.toscrape.com/catalogue/book-{i}_{i + 1000}/index.html" for i in range(n_books)],
        }
    )

    def pick(frac: float) -> np.ndarray:
        return drng.choice(n_books, size=max(1, int(frac * n_books)), replace=False)

    df.loc[pick(0.02), "price_raw"] = df.loc[pick(0.02), "price_raw"].str.replace("£", "Â£", regex=False)
    df.loc[pick(0.005), "price_raw"] = "N/A"
    df.loc[pick(0.005), "title"] = None
    df.loc[pick(0.01), "rating_raw"] = None
    pad = pick(0.03)
    df.loc[pad, "title"] = "  " + df.loc[pad, "title"].astype(object) + "   "
    dups = df.sample(frac=0.01, random_state=int(day % 10_000))
    return pd.concat([df, dups], ignore_index=True)[RAW_COLUMNS]
