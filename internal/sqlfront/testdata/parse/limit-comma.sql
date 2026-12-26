-- LIMIT 5, 10 skips 5 rows and returns 10.
SELECT name FROM customers ORDER BY signup LIMIT 5, 10
-- want:
-- select
-- result name text="name"
-- from customers
-- order by signup
-- limit 10
-- offset 5
