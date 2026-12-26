-- All four SQLite quote forms (L3 F3.2): double quotes, brackets and backticks name columns, single quotes make a string or an alias.
SELECT "Tier", [tier], `TIER`, tier AS 'Tier label', 'tier' FROM "customers" AS [c]
-- want:
-- select
-- result "Tier" text="\"Tier\""
-- result [tier] text="[tier]"
-- result `TIER` text="`TIER`"
-- result tier as 'Tier label' text="tier"
-- result 'tier' text="'tier'"
-- from "customers" as [c]
