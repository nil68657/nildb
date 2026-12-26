-- q15: List the names of the enterprise customers who live in Paris.
SELECT name FROM customers WHERE tier = 'enterprise' AND address_city = 'Paris'
-- want:
-- select
-- result name text="name"
-- from customers
-- where (AND (= tier 'enterprise') (= address_city 'Paris'))
