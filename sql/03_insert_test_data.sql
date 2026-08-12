-- ============================================================
-- 03_insert_test_data.sql
-- Purpose:
-- Insert new employee records into the source PostgreSQL table
-- and verify that Debezium captures the INSERT events.
-- ============================================================

\c EmployeeDB

-- Insert test employee 201
INSERT INTO employees
(
    id,
    first_name,
    last_name,
    department,
    salary
)
VALUES
(
    201,
    'CDC',
    'InsertTest1',
    'Data Engineering',
    70000.00
);

-- Insert test employee 202
INSERT INTO employees
(
    id,
    first_name,
    last_name,
    department,
    salary
)
VALUES
(
    202,
    'CDC',
    'InsertTest2',
    'Data Analytics',
    65000.00
);

-- Insert test employee 203
INSERT INTO employees
(
    id,
    first_name,
    last_name,
    department,
    salary
)
VALUES
(
    203,
    'CDC',
    'InsertTest3',
    'IT',
    60000.00
);

-- Verify inserted records
SELECT *
FROM employees
WHERE id IN (201, 202, 203)
ORDER BY id;