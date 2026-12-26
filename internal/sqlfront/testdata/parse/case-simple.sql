-- A simple CASE without ELSE and a searched CASE inside COUNT (L3 F4.5).
SELECT CASE tier WHEN 'pro' THEN 1 WHEN 'free' THEN 0 END, COUNT(CASE WHEN total IS NOT NULL THEN _id END) FROM customers
-- want:
-- select
-- result (CASE tier (WHEN 'pro' 1) (WHEN 'free' 0)) text="CASE tier WHEN 'pro' THEN 1 WHEN 'free' THEN 0 END"
-- result (call COUNT (CASE (WHEN (IS NOT NULL total) _id))) text="COUNT(CASE WHEN total IS NOT NULL THEN _id END)"
-- from customers
