-- Comments between tokens; a result's text keeps the comment before the next token, as SQLite's label does.
SELECT COUNT( * ) /* rows */ , -- the total
       SUM(total) AS s
  FROM orders /* all of them */
 WHERE status = 'paid' -- only paid

-- want:
-- select
-- result (call COUNT *) text="COUNT( * ) /* rows */"
-- result (call SUM total) as s text="SUM(total)"
-- from orders
-- where (= status 'paid')
