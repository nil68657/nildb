-- LEFT OUTER JOIN with the ON operands reversed.
SELECT o._id, COUNT(oi.sku) FROM orders o LEFT OUTER JOIN orders_items oi ON oi.orders_id = o._id GROUP BY o._id
-- want:
-- select
-- result o._id text="o._id"
-- result (call COUNT oi.sku) text="COUNT(oi.sku)"
-- from orders as o
-- join left orders_items as oi on (= oi.orders_id o._id)
-- group by o._id
