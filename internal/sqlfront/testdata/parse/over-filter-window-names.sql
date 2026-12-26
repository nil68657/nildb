-- OVER, FILTER and WINDOW read as names where SQLite reads them so.
SELECT COUNT(*) over, a filter FROM t window
-- want:
-- select
-- result (call COUNT *) as over text="COUNT(*)"
-- result a as filter text="a"
-- from t as window
