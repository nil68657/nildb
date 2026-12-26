-- q45: How many customers have never placed an order?
SELECT COUNT(*) FROM customers WHERE _id NOT IN (SELECT customer_id FROM orders)
-- want:
-- error: subqueries are not supported @49
