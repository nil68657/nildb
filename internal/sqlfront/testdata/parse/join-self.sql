-- A self join with T1 and T2; the binder refuses it, the parser accepts it.
SELECT T1.city FROM orders AS T1 JOIN orders AS T2 ON T1.city = T2.city WHERE T1._id <> T2._id
-- want:
-- select
-- result T1.city text="T1.city"
-- from orders as T1
-- join inner orders as T2 on (= T1.city T2.city)
-- where (<> T1._id T2._id)
