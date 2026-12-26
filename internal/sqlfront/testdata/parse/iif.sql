-- IIF with three and two arguments and its IF spelling (L3 F4.3).
SELECT SUM(IIF(status = 'refunded', 1, 0)), IIF(total > 5, 'big'), IF(total > 9, 1, 0) FROM orders
-- want:
-- select
-- result (call SUM (call IIF (= status 'refunded') 1 0)) text="SUM(IIF(status = 'refunded', 1, 0))"
-- result (call IIF (> total 5) 'big') text="IIF(total > 5, 'big')"
-- result (call IF (> total 9) 1 0) text="IF(total > 9, 1, 0)"
-- from orders
