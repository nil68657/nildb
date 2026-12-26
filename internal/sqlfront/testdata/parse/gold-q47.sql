-- q47: On which day of the week are the most orders placed? Answer with the day number, where 0 is Sunday.
SELECT strftime('%w', created) FROM orders GROUP BY strftime('%w', created) ORDER BY COUNT(*) DESC LIMIT 1
-- want:
-- select
-- result (call strftime '%w' created) text="strftime('%w', created)"
-- from orders
-- group by (call strftime '%w' created)
-- order by (call COUNT *) desc
-- limit 1
