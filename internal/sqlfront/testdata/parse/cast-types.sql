-- CAST type names of one or more words with optional sizes.
SELECT CAST(a AS REAL), CAST(a AS DOUBLE PRECISION), CAST(a AS VARCHAR(10)), CAST(a AS DECIMAL(10, -2)), CAST(strftime('%H', created) AS INTEGER) FROM orders
-- want:
-- select
-- result (CAST "REAL" a) text="CAST(a AS REAL)"
-- result (CAST "DOUBLE PRECISION" a) text="CAST(a AS DOUBLE PRECISION)"
-- result (CAST "VARCHAR"(10) a) text="CAST(a AS VARCHAR(10))"
-- result (CAST "DECIMAL"(10,-2) a) text="CAST(a AS DECIMAL(10, -2))"
-- result (CAST "INTEGER" (call strftime '%H' created)) text="CAST(strftime('%H', created) AS INTEGER)"
-- from orders
