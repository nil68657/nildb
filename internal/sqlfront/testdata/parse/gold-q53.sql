-- q53: How many different customers placed orders in 2026?
SELECT COUNT(DISTINCT customer_id) FROM orders WHERE strftime('%Y', created) = '2026'
-- want:
-- select
-- result (call COUNT distinct customer_id) text="COUNT(DISTINCT customer_id)"
-- from orders
-- where (= (call strftime '%Y' created) '2026')
