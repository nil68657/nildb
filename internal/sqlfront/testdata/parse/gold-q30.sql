-- q30: What is the average total of refunded orders shipped to Berlin or Munich?
SELECT AVG(total) FROM orders WHERE status = 'refunded' AND city IN ('Berlin', 'Munich')
-- want:
-- select
-- result (call AVG total) text="AVG(total)"
-- from orders
-- where (AND (= status 'refunded') (IN city 'Berlin' 'Munich'))
