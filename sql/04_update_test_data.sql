-- ============================================================
-- 04_update_test_data.sql
-- Purpose:
-- Update existing employees and verify that Debezium captures
-- UPDATE events.
-- ============================================================

\c EmployeeDB

-- Update employee 201
UPDATE employees
SET
    department = 'Cloud Data Engineering',
    salary = 85000.00
WHERE id = 201;

-- Update employee 202
UPDATE employees
SET
    department = 'Data Engineering',
    salary = 80000.00
WHERE id = 202;

-- Verify updated records
SELECT *
FROM employees
WHERE id IN (201, 202)
ORDER BY id;