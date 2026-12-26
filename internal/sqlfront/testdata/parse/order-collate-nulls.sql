-- ORDER BY with COLLATE, DESC, NULLS FIRST and NULLS LAST, an ordinal and ASC.
SELECT name, signup FROM customers ORDER BY name COLLATE NOCASE DESC NULLS LAST, 2 ASC NULLS FIRST, signup
-- want:
-- select
-- result name text="name"
-- result signup text="signup"
-- from customers
-- order by name collate NOCASE desc nulls last
-- order by 2 nulls first
-- order by signup
