-- q06: Which city has the most customers?
SELECT address_city FROM customers GROUP BY address_city ORDER BY COUNT(*) DESC LIMIT 1
-- want:
-- select
-- result address_city text="address_city"
-- from customers
-- group by address_city
-- order by (call COUNT *) desc
-- limit 1
