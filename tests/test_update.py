import time
import psycopg2


SOURCE_DB = {
    "host": "localhost",
    "port": 5432,
    "database": "EmployeeDB",
    "user": "postgres",
    "password": "postgres"
}

TARGET_DB = {
    "host": "localhost",
    "port": 5432,
    "database": "EmployeeDW",
    "user": "postgres",
    "password": "postgres"
}


def get_connection(config):
    return psycopg2.connect(**config)


def get_target_employee(employee_id):

    conn = get_connection(TARGET_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT id, first_name, last_name, department, salary
        FROM employees_target
        WHERE id = %s
        """,
        (employee_id,)
    )

    record = cursor.fetchone()

    cursor.close()
    conn.close()

    return record


def wait_for_updated_record(
    employee_id,
    expected_salary,
    timeout=30
):

    start_time = time.time()

    while time.time() - start_time < timeout:

        record = get_target_employee(employee_id)

        if record:

            salary = float(record[4])

            if salary == expected_salary:
                return record

        time.sleep(1)

    return None


def test_update_employee():

    employee_id = 902

    # ---------------------------------------------------------
    # 1. Create initial employee
    # ---------------------------------------------------------

    conn = get_connection(SOURCE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO employees
        (
            id,
            first_name,
            last_name,
            department,
            salary
        )
        VALUES
        (%s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING
        """,
        (
            employee_id,
            "Test",
            "Update",
            "IT",
            60000.00
        )
    )

    conn.commit()

    cursor.close()
    conn.close()

    # ---------------------------------------------------------
    # 2. Wait for initial INSERT to reach target
    # ---------------------------------------------------------

    start_time = time.time()

    while time.time() - start_time < 30:

        record = get_target_employee(employee_id)

        if record:
            break

        time.sleep(1)

    # ---------------------------------------------------------
    # 3. UPDATE source employee
    # ---------------------------------------------------------

    conn = get_connection(SOURCE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE employees
        SET
            department = %s,
            salary = %s
        WHERE id = %s
        """,
        (
            "Data Engineering",
            85000.00,
            employee_id
        )
    )

    conn.commit()

    cursor.close()
    conn.close()

    # ---------------------------------------------------------
    # 4. Wait for UPDATE CDC event
    # ---------------------------------------------------------

    record = wait_for_updated_record(
        employee_id,
        85000.00
    )

    # ---------------------------------------------------------
    # 5. Validate target
    # ---------------------------------------------------------

    assert record is not None, (
        f"Employee {employee_id} was not updated in target"
    )

    assert record[0] == employee_id
    assert record[3] == "Data Engineering"
    assert float(record[4]) == 85000.00