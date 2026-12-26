-- q29: How many shipped orders went to Toronto?
SELECT COUNT(*) FROM orders WHERE status = 'shipped' AND city = 'Toronto'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (AND (= status 'shipped') (= city 'Toronto'))
