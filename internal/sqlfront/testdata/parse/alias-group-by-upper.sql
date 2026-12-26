-- XiYan groups by an upper-case alias of a STRFTIME call (L3 F6.3).
SELECT STRFTIME('%Y', signup) AS YR, COUNT(*) FROM customers GROUP BY YR
-- want:
-- select
-- result (call STRFTIME '%Y' signup) as YR text="STRFTIME('%Y', signup)"
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- group by YR
