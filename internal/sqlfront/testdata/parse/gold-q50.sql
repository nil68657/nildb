-- q50: List the ids of orders above 900 that went to Lyon.
SELECT _id FROM orders WHERE total > 900 AND city = 'Lyon'
-- want:
-- select
-- result _id text="_id"
-- from orders
-- where (AND (> total 900) (= city 'Lyon'))
