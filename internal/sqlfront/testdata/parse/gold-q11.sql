-- q11: How many customers are on each tier?
SELECT tier, COUNT(*) FROM customers GROUP BY tier
-- want:
-- select
-- result tier text="tier"
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- group by tier
