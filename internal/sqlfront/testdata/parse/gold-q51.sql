-- q51: How many customers have a name starting with A?
SELECT COUNT(*) FROM customers WHERE name LIKE 'A%'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (LIKE name 'A%')
