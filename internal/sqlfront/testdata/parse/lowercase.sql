-- Lower-case keywords throughout (L3 F6.2).
select t1.name from customers as t1 where t1.tier = 'pro' and t1.signup >= '2025-01-01' order by t1.name limit 3
-- want:
-- select
-- result t1.name text="t1.name"
-- from customers as t1
-- where (AND (= t1.tier 'pro') (>= t1.signup '2025-01-01'))
-- order by t1.name
-- limit 3
