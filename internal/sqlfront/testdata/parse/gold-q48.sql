-- q48: How many orders have a total between 100 and 200?
SELECT COUNT(*) FROM orders WHERE total BETWEEN 100 AND 200
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (BETWEEN total 100 200)
