-- q10: What are the names of the 5 customers who signed up most recently?
SELECT name FROM customers ORDER BY signup DESC LIMIT 5
-- want:
-- select
-- result name text="name"
-- from customers
-- order by signup desc
-- limit 5
