-- q14: How many customers in the UK are on the pro or enterprise tier?
SELECT COUNT(*) FROM customers WHERE address_country = 'UK' AND tier IN ('pro', 'enterprise')
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (AND (= address_country 'UK') (IN tier 'pro' 'enterprise'))
