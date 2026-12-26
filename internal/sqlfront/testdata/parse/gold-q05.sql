-- q05: How many customers are there in each country?
SELECT address_country, COUNT(*) FROM customers GROUP BY address_country
-- want:
-- select
-- result address_country text="address_country"
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- group by address_country
