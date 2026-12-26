-- q02: How many customers are on the pro tier?
SELECT COUNT(*) FROM customers WHERE tier = 'pro'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (= tier 'pro')
