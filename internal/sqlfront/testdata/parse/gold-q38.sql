-- q38: Which 3 SKUs brought in the most revenue, counting quantity times price?
SELECT sku FROM orders_items GROUP BY sku ORDER BY SUM(qty * price) DESC LIMIT 3
-- want:
-- select
-- result sku text="sku"
-- from orders_items
-- group by sku
-- order by (call SUM (* qty price)) desc
-- limit 3
