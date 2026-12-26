-- LIMIT with OFFSET.
SELECT name FROM customers ORDER BY signup LIMIT 5 OFFSET 2
-- want:
-- select
-- result name text="name"
-- from customers
-- order by signup
-- limit 5
-- offset 2
