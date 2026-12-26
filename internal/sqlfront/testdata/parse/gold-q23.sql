-- q23: Which 3 cities have the highest average order total?
SELECT city FROM orders GROUP BY city ORDER BY AVG(total) DESC LIMIT 3
-- want:
-- select
-- result city text="city"
-- from orders
-- group by city
-- order by (call AVG total) desc
-- limit 3
