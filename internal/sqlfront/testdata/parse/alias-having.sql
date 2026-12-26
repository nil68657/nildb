-- XiYan uses a result alias in HAVING (L3 F6.3).
SELECT city, COUNT(_id) AS num FROM orders GROUP BY city HAVING num > 1000
-- want:
-- select
-- result city text="city"
-- result (call COUNT _id) as num text="COUNT(_id)"
-- from orders
-- group by city
-- having (> num 1000)
