from kafka import KafkaConsumer
import psycopg2
import json
from datetime import datetime, timezone


# ---------------------------------------------------------
# Kafka configuration
# ---------------------------------------------------------

TOPIC = "employee.public.employees"
BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = "employee-loader-v2"


# ---------------------------------------------------------
# Target PostgreSQL configuration
# ---------------------------------------------------------

DB_HOST = "localhost"
DB_PORT = 5432
DB_NAME = "employeedw"
DB_USER = "postgres"
DB_PASSWORD = "postgres"


# ---------------------------------------------------------
# Kafka Consumer
# ---------------------------------------------------------

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    group_id=GROUP_ID,
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    if x else None
)


# ---------------------------------------------------------
# PostgreSQL connection
# ---------------------------------------------------------

conn = psycopg2.connect(
    host=DB_HOST,
    port=DB_PORT,
    database=DB_NAME,
    user=DB_USER,
    password=DB_PASSWORD
)

conn.autocommit = False

cursor = conn.cursor()

print("Listening for Debezium events...")


# ---------------------------------------------------------
# Helper function
# ---------------------------------------------------------

def convert_created_at(value):
    """
    Debezium PostgreSQL timestamp may arrive as microseconds.
    Convert it to Python datetime.
    """

    if value is None:
        return None

    try:
        return datetime.fromtimestamp(
            int(value) / 1_000_000,
            tz=timezone.utc
        ).replace(tzinfo=None)

    except (ValueError, TypeError):
        return None


def convert_salary(value):
    """
    Convert salary to numeric value.
    """

    if value is None:
        return None

    try:
        return float(value)

    except (ValueError, TypeError):
        print(f"WARNING: Unable to convert salary: {value}")
        return None


# ---------------------------------------------------------
# Process Kafka messages
# ---------------------------------------------------------

for message in consumer:

    try:

        event = message.value

        # Ignore null/tombstone Kafka messages
        if event is None:
            print("Skipping null Kafka message")
            continue

        # Debezium operation
        operation = event.get("op")

        before = event.get("before")
        after = event.get("after")

        print("\n----------------------------------------")
        print(f"Debezium operation: {operation}")
        print(f"Kafka topic: {message.topic}")
        print(f"Kafka partition: {message.partition}")
        print(f"Kafka offset: {message.offset}")

        # -------------------------------------------------
        # INSERT / SNAPSHOT
        # -------------------------------------------------

        if operation in ("c", "r"):

            if after is None:
                print("Skipping event because 'after' is NULL")
                continue

            employee_id = after.get("id")
            first_name = after.get("first_name")
            last_name = after.get("last_name")
            department = after.get("department")
            salary = convert_salary(after.get("salary"))
            created_at = convert_created_at(after.get("created_at"))

            cursor.execute(
                """
                INSERT INTO employees_target
                (
                    id,
                    first_name,
                    last_name,
                    department,
                    salary,
                    created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id)
                DO UPDATE SET
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    department = EXCLUDED.department,
                    salary = EXCLUDED.salary,
                    created_at = EXCLUDED.created_at;
                """,
                (
                    employee_id,
                    first_name,
                    last_name,
                    department,
                    salary,
                    created_at
                )
            )

            conn.commit()

            print(
                f"INSERT/UPSERT successful: "
                f"id={employee_id}, "
                f"name={first_name} {last_name}, "
                f"salary={salary}"
            )

        # -------------------------------------------------
        # UPDATE
        # -------------------------------------------------

        elif operation == "u":

            if after is None:
                print("Skipping UPDATE because 'after' is NULL")
                continue

            employee_id = after.get("id")
            first_name = after.get("first_name")
            last_name = after.get("last_name")
            department = after.get("department")
            salary = convert_salary(after.get("salary"))
            created_at = convert_created_at(after.get("created_at"))

            cursor.execute(
                """
                INSERT INTO employees_target
                (
                    id,
                    first_name,
                    last_name,
                    department,
                    salary,
                    created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id)
                DO UPDATE SET
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    department = EXCLUDED.department,
                    salary = EXCLUDED.salary,
                    created_at = EXCLUDED.created_at;
                """,
                (
                    employee_id,
                    first_name,
                    last_name,
                    department,
                    salary,
                    created_at
                )
            )

            conn.commit()

            print(
                f"UPDATE successful: "
                f"id={employee_id}, salary={salary}"
            )

        # -------------------------------------------------
        # DELETE
        # -------------------------------------------------

        elif operation == "d":

            if before is None:
                print("Skipping DELETE because 'before' is NULL")
                continue

            employee_id = before.get("id")

            cursor.execute(
                """
                DELETE FROM employees_target
                WHERE id = %s;
                """,
                (employee_id,)
            )

            conn.commit()

            print(
                f"DELETE successful: id={employee_id}"
            )

        # -------------------------------------------------
        # Unknown operation
        # -------------------------------------------------

        else:

            print(
                f"Unknown Debezium operation: {operation}"
            )

    except Exception as e:

        print("\nERROR processing Kafka event:")
        print(e)

        conn.rollback()


# ---------------------------------------------------------
# Cleanup
# ---------------------------------------------------------

cursor.close()
conn.close()
consumer.close()