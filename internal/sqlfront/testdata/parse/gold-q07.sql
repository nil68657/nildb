-- q07: How many enterprise customers live in Canada?
SELECT COUNT(*) FROM customers WHERE tier = 'enterprise' AND address_country = 'Canada'
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (AND (= tier 'enterprise') (= address_country 'Canada'))
