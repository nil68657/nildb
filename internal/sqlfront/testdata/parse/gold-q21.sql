-- q21: How many orders are there in each status?
SELECT status, COUNT(*) FROM orders GROUP BY status
-- want:
-- select
-- result status text="status"
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- group by status
