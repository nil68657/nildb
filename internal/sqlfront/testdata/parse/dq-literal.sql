-- XiYan's double-quoted literal (L3 F3.10); the parser keeps it a quoted name and the binder decides.
SELECT COUNT(*) FROM customers WHERE STRFTIME('%Y', signup) = "2025"
-- want:
-- select
-- result (call COUNT *) text="COUNT(*)"
-- from customers
-- where (= (call STRFTIME '%Y' signup) "2025")
