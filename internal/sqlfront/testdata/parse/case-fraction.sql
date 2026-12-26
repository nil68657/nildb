-- The fraction shape three models wrote for q12 (L3 F4.6).
SELECT CAST(SUM(CASE WHEN tier = 'free' THEN 1 ELSE 0 END) AS REAL) / COUNT(*) FROM customers
-- want:
-- select
-- result (/ (CAST "REAL" (call SUM (CASE (WHEN (= tier 'free') 1) (ELSE 0)))) (call COUNT *)) text="CAST(SUM(CASE WHEN tier = 'free' THEN 1 ELSE 0 END) AS REAL) / COUNT(*)"
-- from customers
