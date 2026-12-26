-- q25: How many orders were placed in each month of 2025? Return the month as a two-digit number, such as 03, and the count.
SELECT strftime('%m', created), COUNT(*) FROM orders WHERE strftime('%Y', created) = '2025' GROUP BY strftime('%m', created)
-- want:
-- select
-- result (call strftime '%m' created) text="strftime('%m', created)"
-- result (call COUNT *) text="COUNT(*)"
-- from orders
-- where (= (call strftime '%Y' created) '2025')
-- group by (call strftime '%m' created)
