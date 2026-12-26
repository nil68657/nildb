-- q27: What are the 5 largest order totals?
SELECT total FROM orders ORDER BY total DESC LIMIT 5
-- want:
-- select
-- result total text="total"
-- from orders
-- order by total desc
-- limit 5
