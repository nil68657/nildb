-- SELECT * and t.* with DISTINCT and a trailing semicolon.
SELECT DISTINCT *, o.*, "o".* FROM orders AS o;
-- want:
-- select distinct
-- result *
-- result o.*
-- result "o".*
-- from orders as o
