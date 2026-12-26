-- q44: What is the average order total for each customer tier?
SELECT c.tier, AVG(o.total) FROM orders AS o JOIN customers AS c ON c._id = o.customer_id GROUP BY c.tier
-- want:
-- select
-- result c.tier text="c.tier"
-- result (call AVG o.total) text="AVG(o.total)"
-- from orders as o
-- join inner customers as c on (= c._id o.customer_id)
-- group by c.tier
