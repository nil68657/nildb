-- q22: What is the total revenue of each city, highest first?
SELECT city, SUM(total) FROM orders GROUP BY city ORDER BY SUM(total) DESC
-- want:
-- select
-- result city text="city"
-- result (call SUM total) text="SUM(total)"
-- from orders
-- group by city
-- order by (call SUM total) desc
