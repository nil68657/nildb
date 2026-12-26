-- q26: What was the total revenue in March 2026?
SELECT SUM(total) FROM orders WHERE created >= '2026-03-01' AND created < '2026-04-01'
-- want:
-- select
-- result (call SUM total) text="SUM(total)"
-- from orders
-- where (AND (>= created '2026-03-01') (< created '2026-04-01'))
