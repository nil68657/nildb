-- q34: Which SKU sold the most units?
SELECT sku FROM orders_items GROUP BY sku ORDER BY SUM(qty) DESC LIMIT 1
-- want:
-- select
-- result sku text="sku"
-- from orders_items
-- group by sku
-- order by (call SUM qty) desc
-- limit 1
