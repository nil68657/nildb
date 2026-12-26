-- q37: What is the revenue from SKU-012 line items, counting quantity times price?
SELECT SUM(qty * price) FROM orders_items WHERE sku = 'SKU-012'
-- want:
-- select
-- result (call SUM (* qty price)) text="SUM(qty * price)"
-- from orders_items
-- where (= sku 'SKU-012')
