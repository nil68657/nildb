-- q24: How many orders were placed in 2026?
SELECT COUNT(*) FROM orders WHERE strftime('%Y', created) = '2026'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (= (call strftime '%Y' created) '2026')
