from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "Employee.public.employees",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="employee-consumer",

    value_deserializer=lambda x:
        json.loads(x.decode("utf-8")) if x else None
)

print("Waiting for Debezium events...\n")

for message in consumer:

    if message.value is None:
        print("Skipping Tombstone Record")
        continue

    print("=" * 60)
    print(json.dumps(message.value, indent=4))

    