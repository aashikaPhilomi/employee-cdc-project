from kafka import KafkaProducer
import json
import time


# ---------------------------------------------------------
# Kafka Configuration
# ---------------------------------------------------------

BOOTSTRAP_SERVERS = "localhost:9092"

# Use the SAME topic used by your postgres_loader.py
TOPIC = "employee.public.employees"


# ---------------------------------------------------------
# Create Kafka Producer
# ---------------------------------------------------------

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)


# ---------------------------------------------------------
# Function to send CDC event
# ---------------------------------------------------------

def send_event(event):
    """
    Send a CDC-style event to Kafka.
    """

    future = producer.send(TOPIC, value=event)

    # Wait for Kafka acknowledgement
    record_metadata = future.get(timeout=10)

    print("\n----------------------------------------")
    print("CDC EVENT SENT")
    print("----------------------------------------")
    print(f"Topic     : {record_metadata.topic}")
    print(f"Partition : {record_metadata.partition}")
    print(f"Offset    : {record_metadata.offset}")
    print("Event:")
    print(json.dumps(event, indent=4))


# ---------------------------------------------------------
# INSERT Event
# ---------------------------------------------------------

insert_event = {
    "before": None,
    "after": {
        "id": 1001,
        "first_name": "Test",
        "last_name": "Producer",
        "department": "Data Engineering",
        "salary": "90000.00",
        "created_at": "2026-08-11 10:00:00"
    },
    "op": "c"
}


# ---------------------------------------------------------
# UPDATE Event
# ---------------------------------------------------------

update_event = {
    "before": {
        "id": 1001,
        "first_name": "Test",
        "last_name": "Producer",
        "department": "Data Engineering",
        "salary": "90000.00",
        "created_at": "2026-08-11 10:00:00"
    },
    "after": {
        "id": 1001,
        "first_name": "Test",
        "last_name": "Producer",
        "department": "Data Engineering",
        "salary": "95000.00",
        "created_at": "2026-08-11 10:00:00"
    },
    "op": "u"
}


# ---------------------------------------------------------
# DELETE Event
# ---------------------------------------------------------

delete_event = {
    "before": {
        "id": 1001,
        "first_name": "Test",
        "last_name": "Producer",
        "department": "Data Engineering",
        "salary": "95000.00",
        "created_at": "2026-08-11 10:00:00"
    },
    "after": None,
    "op": "d"
}


# ---------------------------------------------------------
# Main Program
# ---------------------------------------------------------

if __name__ == "__main__":

    print("========================================")
    print(" Employee CDC Test Producer")
    print("========================================")
    print(f"Kafka Server : {BOOTSTRAP_SERVERS}")
    print(f"Kafka Topic  : {TOPIC}")

    try:

        # ---------------------------------------------
        # INSERT
        # ---------------------------------------------

        print("\nSending INSERT event...")
        send_event(insert_event)

        time.sleep(2)

        # ---------------------------------------------
        # UPDATE
        # ---------------------------------------------

        print("\nSending UPDATE event...")
        send_event(update_event)

        time.sleep(2)

        # ---------------------------------------------
        # DELETE
        # ---------------------------------------------

        print("\nSending DELETE event...")
        send_event(delete_event)

        print("\n========================================")
        print("All test CDC events sent successfully.")
        print("========================================")

    except Exception as e:

        print("\nERROR while sending Kafka event:")
        print(e)

    finally:

        producer.flush()
        producer.close()

        print("\nKafka producer closed.")