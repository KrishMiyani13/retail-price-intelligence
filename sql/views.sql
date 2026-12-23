DROP VIEW IF EXISTS v_price_drops;

DROP VIEW IF EXISTS v_category_summary;

DROP VIEW IF EXISTS v_price_history;

CREATE VIEW v_price_history AS
SELECT
    f.book_id,
    f.snapshot_date,
    f.price_gbp,
    LAG(f.price_gbp) OVER (PARTITION BY f.book_id ORDER BY f.snapshot_date) AS prev_price_gbp,
    ROUND(
        100.0 * (f.price_gbp - LAG(f.price_gbp) OVER (PARTITION BY f.book_id ORDER BY f.snapshot_date))
        / NULLIF(LAG(f.price_gbp) OVER (PARTITION BY f.book_id ORDER BY f.snapshot_date), 0),
        2
    ) AS pct_change
FROM fact_price_snapshot f;

CREATE VIEW v_category_summary AS
SELECT
    c.category_name,
    COUNT(*)                                        AS books,
    ROUND(AVG(f.price_gbp), 2)                      AS avg_price_gbp,
    MIN(f.price_gbp)                                AS min_price_gbp,
    MAX(f.price_gbp)                                AS max_price_gbp,
    ROUND(AVG(b.rating), 2)                         AS avg_rating,
    SUM(CASE WHEN f.in_stock = 1 THEN 1 ELSE 0 END) AS in_stock_books
FROM fact_price_snapshot f
JOIN dim_book b     ON b.book_id = f.book_id
JOIN dim_category c ON c.category_key = b.category_key
WHERE f.snapshot_date = (SELECT MAX(snapshot_date) FROM fact_price_snapshot)
GROUP BY c.category_name;

CREATE VIEW v_price_drops AS
SELECT
    h.book_id,
    b.title,
    c.category_name,
    h.snapshot_date,
    h.prev_price_gbp,
    h.price_gbp,
    h.pct_change
FROM v_price_history h
JOIN dim_book b     ON b.book_id = h.book_id
JOIN dim_category c ON c.category_key = b.category_key
WHERE h.snapshot_date = (SELECT MAX(snapshot_date) FROM fact_price_snapshot)
  AND h.pct_change < 0;
