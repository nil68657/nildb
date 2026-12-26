-- q57: How many customers signed up before 2024?
SELECT COUNT(*) FROM customers WHERE signup < '2024-01-01'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (< signup '2024-01-01')
