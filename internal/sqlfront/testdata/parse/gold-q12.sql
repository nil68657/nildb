-- q12: What fraction of customers are on the free tier, as a number between 0 and 1?
SELECT CAST(SUM(tier = 'free') AS REAL) / COUNT(*) FROM customers
-- want:
-- select
-- result (/ (CAST "REAL" (call SUM (= tier 'free'))) (call COUNT *)) text="CAST(SUM(tier = 'free') AS REAL) / COUNT(*)"
-- from customers
