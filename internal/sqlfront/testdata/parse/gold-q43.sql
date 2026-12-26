-- q43: How many orders were placed by customers who live in London?
SELECT COUNT(*) FROM orders AS o JOIN customers AS c ON c._id = o.customer_id WHERE c.address_city = 'London'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from orders as o
-- join inner customers as c on (= c._id o.customer_id)
-- where (= c.address_city 'London')
