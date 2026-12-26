-- q33: How many units of SKU-007 were sold?
SELECT SUM(qty) FROM orders_items WHERE sku = 'SKU-007'
-- want:
-- select
-- result (call SUM qty) text="SUM(qty)"
-- from orders_items
-- where (= sku 'SKU-007')
