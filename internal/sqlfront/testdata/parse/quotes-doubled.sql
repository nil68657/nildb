-- Doubled quote characters inside each quote form.
SELECT "a""b", `c``d`, 'it''s', [e"f] FROM t
-- want:
-- select
-- result "a""b" text="\"a\"\"b\""
-- result `c``d` text="`c``d`"
-- result 'it''s' text="'it''s'"
-- result [e"f] text="[e\"f]"
-- from t
