-- q46: How many orders were created during the hours 9 through 16 UTC, inclusive?
SELECT COUNT(*) FROM orders WHERE CAST(strftime('%H', created) AS INTEGER) BETWEEN 9 AND 16
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (BETWEEN (CAST "INTEGER" (call strftime '%H' created)) 9 16)
