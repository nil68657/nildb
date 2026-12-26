-- q03: How many customers live in Berlin?
SELECT COUNT(*) FROM customers WHERE address_city = 'Berlin'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (= address_city 'Berlin')
