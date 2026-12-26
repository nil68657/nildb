-- q35: On average, how many line items does an order have?
SELECT CAST(COUNT(*) AS REAL) / (SELECT COUNT(*) FROM orders) FROM orders_items
-- want:
-- error: subqueries are not supported @33
