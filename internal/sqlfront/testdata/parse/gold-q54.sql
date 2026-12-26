-- q54: Which status has the highest average order total?
SELECT status FROM orders GROUP BY status ORDER BY AVG(total) DESC LIMIT 1
-- want:
-- select
-- result status text="status"
-- from orders
-- group by status
-- order by (call AVG total) desc
-- limit 1
