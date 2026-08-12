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


def wait_for_target_record(employee_id, timeout=30):
    """
    Wait until the CDC loader writes the employee
    into EmployeeDW.employees_target.
    """

    start_time = time.time()

    while time.time() - start_time < timeout:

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

        if record:
            return record

        time.sleep(1)

    return None


def test_insert_employee():

    employee_id = 901

    # ---------------------------------------------------------
    # 1. Insert record into SOURCE database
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
        """,
        (
            employee_id,
            "Test",
            "Insert",
            "Data Engineering",
            70000.00
        )
    )

    conn.commit()

    cursor.close()
    conn.close()

    # ---------------------------------------------------------
    # 2. Wait for Debezium → Kafka → Loader
    # ---------------------------------------------------------

    record = wait_for_target_record(employee_id)

    # ---------------------------------------------------------
    # 3. Validate TARGET database
    # ---------------------------------------------------------

    assert record is not None, (
        f"Employee {employee_id} was not found in employees_target"
    )

    assert record[0] == employee_id
    assert record[1] == "Test"
    assert record[2] == "Insert"
    assert record[3] == "Data Engineering"
    assert float(record[4]) == 70000.00