-- Several trailing semicolons and a comment after the statement.
SELECT DISTINCT address_country FROM customers;; ; -- done
-- want:
-- select distinct
-- result address_country text="address_country"
-- from customers
