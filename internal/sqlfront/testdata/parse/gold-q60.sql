-- q60: How many orders contain more than 3 line items?
SELECT COUNT(*) FROM (SELECT orders_id FROM orders_items GROUP BY orders_id HAVING COUNT(*) > 3)
-- want:
-- error: subqueries are not supported @22
