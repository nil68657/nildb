-- Every predicate form of design section 8.2.
SELECT a FROM t WHERE a IN (1, 2) AND b NOT IN ('x') AND c BETWEEN 1 AND 2 AND d NOT BETWEEN 3 AND 4 AND e LIKE 'A%' AND f NOT LIKE 'a!%' ESCAPE '!' AND g GLOB 'x*' AND h NOT GLOB '?' AND i IS NULL AND j IS NOT NULL AND k ISNULL AND l NOTNULL AND m NOT NULL AND n IS 1 AND o IS NOT 2 AND p == 1 AND q != 2 AND r <> 3
-- want:
-- select
-- result a text="a"
-- from t
-- where (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (AND (IN a 1 2) (NOT IN b 'x')) (BETWEEN c 1 2)) (NOT BETWEEN d 3 4)) (LIKE e 'A%')) (NOT LIKE f 'a!%' ESCAPE '!')) (GLOB g 'x*')) (NOT GLOB h '?')) (IS NULL i)) (IS NOT NULL j)) (IS NULL k)) (IS NOT NULL l)) (IS NOT NULL m)) (IS n 1)) (IS NOT o 2)) (= p 1)) (<> q 2)) (<> r 3))
