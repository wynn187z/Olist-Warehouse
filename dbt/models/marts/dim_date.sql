WITH spine AS (
    SELECT generate_series(
        DATE '2016-01-01',
        DATE '2019-12-31',
        INTERVAL '1 day'
    )::date AS date_day
)
SELECT
    date_day,
    EXTRACT(YEAR FROM date_day)::int AS year,
    EXTRACT(QUARTER FROM date_day)::int AS quarter,
    EXTRACT(MONTH FROM date_day)::int AS month,
    TRIM(TO_CHAR(date_day, 'Month')) AS month_name,
    TO_CHAR(date_day, 'YYYY-MM') AS year_month,
    EXTRACT(WEEK FROM date_day)::int AS week_of_year,
    EXTRACT(DAY FROM date_day)::int AS day_of_month,
    EXTRACT(ISODOW FROM date_day)::int AS day_of_week,
    (EXTRACT(ISODOW FROM date_day)::int IN (6, 7)) AS is_weekend
FROM spine
ORDER BY date_day
