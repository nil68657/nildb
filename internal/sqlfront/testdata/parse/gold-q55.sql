-- q55: How many orders went to Seattle in 2025?
SELECT COUNT(*) FROM orders WHERE city = 'Seattle' AND strftime('%Y', created) = '2025'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (AND (= city 'Seattle') (= (call strftime '%Y' created) '2025'))
