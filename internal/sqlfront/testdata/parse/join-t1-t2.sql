-- BIRD-style T1/T2 aliases on an inner join (L3 F6.1).
SELECT T1.name, T2.total FROM customers AS T1 INNER JOIN orders AS T2 ON T1._id = T2.customer_id WHERE T2.status = 'shipped'
-- want:
-- select
-- result T1.name text="T1.name"
-- result T2.total text="T2.total"
-- from customers as T1
-- join inner orders as T2 on (= T1._id T2.customer_id)
-- where (= T2.status 'shipped')
