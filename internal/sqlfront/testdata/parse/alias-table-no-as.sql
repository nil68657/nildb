-- Table aliases without AS, as Arctic writes them (L3 F6.3, F6.4).
SELECT o.city, SUM(o.total) FROM orders o WHERE o.status = 'shipped' GROUP BY o.city
-- want:
-- select
-- result o.city text="o.city"
-- result (call SUM o.total) text="SUM(o.total)"
-- from orders as o
-- where (= o.status 'shipped')
-- group by o.city
