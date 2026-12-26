-- q08: How many customers signed up in 2025?
SELECT COUNT(*) FROM customers WHERE strftime('%Y', signup) = '2025'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (= (call strftime '%Y' signup) '2025')
