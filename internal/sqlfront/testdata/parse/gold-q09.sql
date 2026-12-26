-- q09: How many customers signed up in each year? Return the year and the count.
SELECT strftime('%Y', signup), COUNT(*) FROM customers GROUP BY strftime('%Y', signup)
-- want:
-- select
-- result (call strftime '%Y' signup) text="strftime('%Y', signup)"
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- group by (call strftime '%Y' signup)
