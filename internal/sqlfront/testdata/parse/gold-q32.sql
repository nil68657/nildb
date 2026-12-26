-- q32: What is the total quantity of items sold across all orders?
SELECT SUM(qty) FROM orders_items
-- want:
-- select
-- result (call SUM qty) text="SUM(qty)"
-- from orders_items
