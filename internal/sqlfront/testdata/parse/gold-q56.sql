-- q56: What was the total revenue in each year? Return the year and the revenue.
SELECT strftime('%Y', created), SUM(total) FROM orders GROUP BY strftime('%Y', created)
-- want:
-- select
-- result (call strftime '%Y' created) text="strftime('%Y', created)"
-- result (call SUM total) text="SUM(total)"
-- from orders
-- group by (call strftime '%Y' created)
