-- ============================================================
-- 05_delete_test_data.sql
-- Purpose:
-- Delete an employee from the source table and verify that
-- Debezium captures the DELETE event.
-- ============================================================

\c EmployeeDB

-- Delete employee 203
DELETE FROM employees
WHERE id = 203;

-- Verify that employee 203 no longer exists
SELECT *
FROM employees
WHERE id = 203;