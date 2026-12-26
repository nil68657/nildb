-- q40: What is the average quantity per line item for SKU-020?
SELECT AVG(qty) FROM orders_items WHERE sku = 'SKU-020'
-- want:
-- select
-- result (call AVG qty) text="AVG(qty)"
-- from orders_items
-- where (= sku 'SKU-020')
