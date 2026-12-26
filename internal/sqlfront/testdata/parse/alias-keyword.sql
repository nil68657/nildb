-- Keyword-like aliases without AS: year and count parse as names (L3 F1.8).
SELECT strftime('%Y', signup) year, COUNT(*) count FROM customers GROUP BY year ORDER BY count DESC
-- want:
-- select
-- result (call strftime '%Y' signup) as year text="strftime('%Y', signup)"
-- result (call COUNT *) as count text="COUNT(*)"
-- from customers
-- group by year
-- order by count desc
