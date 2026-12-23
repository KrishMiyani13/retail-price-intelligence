-- Example analytical queries (CTEs, window functions, ranking). Run with: sqlite3 data/warehouse.db < sql/analytics_queries.sql

-- 1) Cheapest 3 books per category on the latest snapshot (ROW_NUMBER)
WITH latest AS (
    SELECT * FROM fact_price_snapshot
    WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM fact_price_snapshot)
), ranked AS (
    SELECT c.category_name, b.title, l.price_gbp,
           ROW_NUMBER() OVER (PARTITION BY c.category_name ORDER BY l.price_gbp) AS rn
    FROM latest l
    JOIN dim_book b ON b.book_id = l.book_id
    JOIN dim_category c ON c.category_key = b.category_key
)
SELECT * FROM ranked WHERE rn <= 3 ORDER BY category_name, rn;

-- 2) 3-snapshot moving average price per book (window frame)
SELECT book_id, snapshot_date, price_gbp,
       ROUND(AVG(price_gbp) OVER (
           PARTITION BY book_id ORDER BY snapshot_date
           ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS moving_avg_3
FROM fact_price_snapshot
ORDER BY book_id, snapshot_date
LIMIT 30;

-- 3) Categories ranked by average absolute day-over-day price movement (volatility)
SELECT c.category_name,
       ROUND(AVG(ABS(h.pct_change)), 3) AS avg_abs_pct_change,
       COUNT(*) AS observations
FROM v_price_history h
JOIN dim_book b ON b.book_id = h.book_id
JOIN dim_category c ON c.category_key = b.category_key
WHERE h.pct_change IS NOT NULL
GROUP BY c.category_name
ORDER BY avg_abs_pct_change DESC
LIMIT 10;

-- 4) Pipeline health: last 10 runs
SELECT snapshot_date, source, rows_extracted, rows_loaded, rows_rejected, status, started_at
FROM pipeline_run
ORDER BY started_at DESC
LIMIT 10;
