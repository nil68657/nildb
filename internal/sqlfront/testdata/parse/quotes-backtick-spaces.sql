-- Backticked names with spaces, as BIRD gold SQL writes them (L3 F6.1).
SELECT `Customer Name`, T1.`Order Total` FROM `Order Lines` AS T1 WHERE T1.`Order Total` > 10 ORDER BY `Customer Name`
-- want:
-- select
-- result `Customer Name` text="`Customer Name`"
-- result T1.`Order Total` text="T1.`Order Total`"
-- from `Order Lines` as T1
-- where (> T1.`Order Total` 10)
-- order by `Customer Name`
