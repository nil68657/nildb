-- q31: How many orders has customer 42 placed?
SELECT COUNT(*) FROM orders WHERE customer_id = 42
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (= customer_id 42)
