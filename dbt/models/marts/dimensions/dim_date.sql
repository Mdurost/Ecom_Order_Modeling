SELECT
    date_day AS date
FROM generate_series('2016-01-01'::date, '2025-12-31'::date, interval '1 day') date_day