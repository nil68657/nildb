-- Arctic's derived table for q59 (L3 F6.4) is refused at its inner SELECT.
SELECT COUNT(*) FROM (SELECT city FROM orders GROUP BY city HAVING COUNT(_id) > 1000) AS filtered_cities
-- want:
-- error: subqueries are not supported @22
