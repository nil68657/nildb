-- q49: How many orders are paid or shipped?
SELECT COUNT(*) FROM orders WHERE status IN ('paid', 'shipped')
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (IN status 'paid' 'shipped')
