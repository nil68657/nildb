-- q36: How many orders contain SKU-001?
SELECT COUNT(DISTINCT orders_id) FROM orders_items WHERE sku = 'SKU-001'
-- want:
-- select
-- result (call COUNT distinct orders_id) text="COUNT(DISTINCT orders_id)"
-- from orders_items
-- where (= sku 'SKU-001')
