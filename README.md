# Project 1: Retail Price Intelligence Pipeline

**Web scraping → Pandas ETL → SQL warehouse → FastAPI, orchestrated with Airflow.**
Tracks daily book prices, keeps a full price history, and serves it through a REST API.

```
books.toscrape.com ──scrape──► data/raw/<date>.csv ──Pandas clean + validate──► data/staging/<date>/*.csv
   (requests + BeautifulSoup)     (landing zone)       (rejects quarantined)            │ quality gate
                                                                                         ▼
 FastAPI  ◄── SQL views (LAG, window functions) ◄── star schema in SQLite / PostgreSQL (idempotent upserts)
 /books /categories/summary /analytics/price-drops /books/{id}/price-history
```

## Run it
```bash
pip install -r requirements.txt
export PYTHONPATH=src

# one daily snapshot (offline = realistic messy generated data; web = live scrape)
python -m pipeline.run --source offline --date 2026-01-15
python -m pipeline.run --source web --max-categories 2 --max-pages 2      # needs internet

uvicorn api.main:app --app-dir src --reload        # http://127.0.0.1:8000/docs
pytest -q                                          # 10 tests
```
PostgreSQL + API in Docker: `docker compose up -d db api`, then `docker compose run --rm etl --source offline`.
Airflow: copy `dags/price_pipeline_dag.py` into your Airflow `dags/` folder with `src/` on `PYTHONPATH`.

## What it does
| Stage | Detail |
|---|---|
| Extract | Polite scraper: retries with exponential backoff, request delay, category + pagination crawling. Offline mode generates the same raw shape, including real-world dirt. |
| Transform (Pandas) | Parses `£`/mojibake prices, maps star-rating words, cleans whitespace, derives a stable hashed `book_id`, splits into dimension and fact tables, rejects bad rows with a reason (`missing_required_field`, `invalid_price`, `duplicate`). |
| Quality gate | Batch fails if reject rate > 20%, duplicate keys appear, or prices leave the allowed range. Load never runs on a failed batch. |
| Load (SQL) | Star schema (`dim_category`, `dim_book`, `fact_price_snapshot`) plus a `pipeline_run` audit table. `INSERT ... ON CONFLICT` upserts make re-runs and backfills safe. |
| Analytics | Views using `LAG`, `ROW_NUMBER`, moving averages (`sql/`). |
| Serve | FastAPI with Pydantic models, filtering, pagination, 404/422 handling, dependency-injected DB connections. |

## Measured results (offline mode, this repo's tests and a 30-day run)
- 30 daily snapshots, **36,360 raw rows → 34,946 fact rows**, 1,200 distinct books, whole run in ~2.4 s.
- ~4% of rows per day quarantined (duplicates, bad prices, missing titles).
- 10 automated tests: parser (HTML fixture), cleaning rules, quality gate, idempotent re-run, all API endpoints.

## Honest notes
- The live scraper could not be exercised in the authoring sandbox (outbound network blocked). Its parsing is unit-tested against an HTML fixture. **Run the `--source web` command once yourself before claiming live scraping.**
- The Airflow DAG is syntax-checked but was not run on an Airflow instance.
- Scrape only sites that allow it; books.toscrape.com is built for practice.
