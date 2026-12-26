-- q52: What is the smallest order total in each status?
SELECT status, MIN(total) FROM orders GROUP BY status
-- want:
-- select
-- result status text="status"
-- result (call MIN total) text="MIN(total)"
-- from orders
-- group by status
