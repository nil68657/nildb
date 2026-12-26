-- q39: How many units were sold in shipped orders?
SELECT SUM(i.qty) FROM orders_items AS i JOIN orders AS o ON o._id = i.orders_id WHERE o.status = 'shipped'
-- want:
-- select
-- result (call SUM i.qty) text="SUM(i.qty)"
-- from orders_items as i
-- join inner orders as o on (= o._id i.orders_id)
-- where (= o.status 'shipped')
