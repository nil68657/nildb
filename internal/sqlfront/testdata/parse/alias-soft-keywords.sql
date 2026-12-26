-- SQLite keywords that read as names: key, first, last, replace, and AS left.
SELECT key, first AS last, replace(a, 'x', 'y') value, date, time FROM t AS left
-- want:
-- select
-- result key text="key"
-- result first as last text="first"
-- result (call replace a 'x' 'y') as value text="replace(a, 'x', 'y')"
-- result date text="date"
-- result time text="time"
-- from t as left
