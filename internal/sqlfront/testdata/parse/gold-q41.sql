-- q41: How many line items have a quantity of 5?
SELECT COUNT(*) FROM orders_items WHERE qty = 5
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders_items
-- where (= qty 5)
