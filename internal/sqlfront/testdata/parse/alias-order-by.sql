-- Arctic orders by its result alias (L3 F6.3).
SELECT city, SUM(total) AS total_revenue FROM orders GROUP BY city ORDER BY total_revenue DESC
-- want:
-- select
-- result city text="city"
-- result (call SUM total) as total_revenue text="SUM(total)"
-- from orders
-- group by city
-- order by total_revenue desc
