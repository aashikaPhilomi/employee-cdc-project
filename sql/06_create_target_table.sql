-- ============================================================
-- 06_create_target_table.sql
-- Purpose:
-- Create the PostgreSQL target table where CDC data will be
-- loaded by postgres_loader.py.
-- ============================================================

\c EmployeeDW

-- Remove the table if it already exists.
-- WARNING: This deletes existing target data.
DROP TABLE IF EXISTS employees_target;

-- Create target table
CREATE TABLE employees_target
(
    id          INTEGER PRIMARY KEY,
    first_name  VARCHAR(100),
    last_name   VARCHAR(100),
    department  VARCHAR(100),
    salary      NUMERIC(10,2),
    created_at  TIMESTAMP
);

-- Verify table structure
\d employees_target