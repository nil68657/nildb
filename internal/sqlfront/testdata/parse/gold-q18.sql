-- q18: What is the total revenue from shipped orders?
SELECT SUM(total) FROM orders WHERE status = 'shipped'
-- want:
-- select
-- result (call SUM total) text="SUM(total)"
-- from orders
-- where (= status 'shipped')
