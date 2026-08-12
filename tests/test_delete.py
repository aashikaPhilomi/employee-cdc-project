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


def employee_exists_in_target(employee_id):

    conn = get_connection(TARGET_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM employees_target
        WHERE id = %s
        """,
        (employee_id,)
    )

    count = cursor.fetchone()[0]

    cursor.close()
    conn.close()

    return count > 0


def wait_until_deleted(employee_id, timeout=30):

    start_time = time.time()

    while time.time() - start_time < timeout:

        if not employee_exists_in_target(employee_id):
            return True

        time.sleep(1)

    return False


def test_delete_employee():

    employee_id = 903

    # ---------------------------------------------------------
    # 1. Insert employee into SOURCE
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
            "Delete",
            "Finance",
            55000.00
        )
    )

    conn.commit()

    cursor.close()
    conn.close()

    # ---------------------------------------------------------
    # 2. Wait for INSERT to reach target
    # ---------------------------------------------------------

    start_time = time.time()

    while time.time() - start_time < 30:

        if employee_exists_in_target(employee_id):
            break

        time.sleep(1)

    # ---------------------------------------------------------
    # 3. DELETE from source
    # ---------------------------------------------------------

    conn = get_connection(SOURCE_DB)
    cursor = conn.cursor()

    cursor.execute(
        """
        DELETE FROM employees
        WHERE id = %s
        """,
        (employee_id,)
    )

    conn.commit()

    cursor.close()
    conn.close()

    # ---------------------------------------------------------
    # 4. Wait for DELETE CDC event
    # ---------------------------------------------------------

    deleted = wait_until_deleted(employee_id)

    # ---------------------------------------------------------
    # 5. Validate target
    # ---------------------------------------------------------

    assert deleted, (
        f"Employee {employee_id} still exists in target"
    )