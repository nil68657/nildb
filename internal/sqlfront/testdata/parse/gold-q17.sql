-- q17: How many orders were refunded?
SELECT COUNT(*) FROM orders WHERE status = 'refunded'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (= status 'refunded')
