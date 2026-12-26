-- Identifiers may use any byte from 0x80, as in SQLite.
SELECT città AS città_2, COUNT(*) AS 总数 FROM ordini
-- want:
-- select
-- result città as città_2 text="città"
-- result (call COUNT *) as 总数 text="COUNT(*)"
-- from ordini
