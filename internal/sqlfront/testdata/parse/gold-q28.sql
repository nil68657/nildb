-- q28: How many orders have a total above 500?
SELECT COUNT(*) FROM orders WHERE total > 500
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (> total 500)
