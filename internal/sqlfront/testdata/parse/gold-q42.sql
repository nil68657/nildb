-- q42: What is the total revenue from enterprise customers?
SELECT SUM(o.total) FROM orders AS o JOIN customers AS c ON c._id = o.customer_id WHERE c.tier = 'enterprise'
-- want:
-- select
-- result (call SUM o.total) text="SUM(o.total)"
-- from orders as o
-- join inner customers as c on (= c._id o.customer_id)
-- where (= c.tier 'enterprise')
