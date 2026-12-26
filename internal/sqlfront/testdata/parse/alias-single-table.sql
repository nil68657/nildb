-- A single-table query with a qualified alias (Arctic q37, L3 F6.4).
SELECT SUM(oi.qty) FROM orders_items oi WHERE oi.sku = 'SKU-012'
-- want:
-- select
-- result (call SUM oi.qty) text="SUM(oi.qty)"
-- from orders_items as oi
-- where (= oi.sku 'SKU-012')
