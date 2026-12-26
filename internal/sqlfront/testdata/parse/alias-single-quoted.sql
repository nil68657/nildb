-- Single-quoted aliases on a result and a table (L3 F1.10).
SELECT city AS 'my city', COUNT(*) 'n' FROM orders 'o' GROUP BY city ORDER BY 'my city'
-- want:
-- select
-- result city as 'my city' text="city"
-- result (call COUNT *) as 'n' text="COUNT(*)"
-- from orders as 'o'
-- group by city
-- order by 'my city'
