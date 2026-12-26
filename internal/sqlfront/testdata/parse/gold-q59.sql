-- q59: How many cities have more than 1000 orders?
SELECT COUNT(*) FROM (SELECT city FROM orders GROUP BY city HAVING COUNT(*) > 1000)
-- want:
-- error: subqueries are not supported @22
