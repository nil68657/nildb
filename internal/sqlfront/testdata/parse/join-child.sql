-- The parent and child table join Arctic wrote for q39 (L3 F2.7).
SELECT SUM(oi.qty) FROM orders o JOIN orders_items oi ON o._id = oi.orders_id WHERE o.status = 'shipped'
-- want:
-- select
-- result (call SUM oi.qty) text="SUM(oi.qty)"
-- from orders as o
-- join inner orders_items as oi on (= o._id oi.orders_id)
-- where (= o.status 'shipped')
