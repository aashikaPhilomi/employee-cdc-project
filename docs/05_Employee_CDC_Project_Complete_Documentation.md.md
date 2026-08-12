**Employee CDC Project**

**Complete End-to-End Technical Documentation**

_PostgreSQL → Debezium → Kafka Connect → Kafka → Python → PostgreSQL_

| Item        | Current Implementation                        |
| ----------- | --------------------------------------------- |
| Source      | PostgreSQL EmployeeDB.public.employees        |
| CDC         | Debezium PostgreSQL connector                 |
| Transport   | Kafka + Kafka Connect                         |
| Topic       | employee.public.employees                     |
| Consumers   | debezium_consumer.py and postgres_loader.py   |
| Destination | PostgreSQL EmployeeDW.public.employees_target |
| Spark       | Excluded from final architecture              |
| Medallion   | Excluded from final architecture              |
| Monitoring  | Excluded from final architecture              |

# 1\. Executive Summary

This project implements an incremental Change Data Capture (CDC) pipeline for employee data. PostgreSQL EmployeeDB is the source, Debezium captures database changes, Kafka Connect runs the connector, Kafka stores the CDC events, Python consumes the events, and PostgreSQL EmployeeDW is the target.

The key objective is to propagate only changes after the initial snapshot rather than repeatedly copying the complete source table.

# 2\. Final Architecture

PostgreSQL EmployeeDB  
│  
▼  
Debezium  
│  
▼  
Kafka Connect  
│  
▼  
employee.public.employees  
│  
├──────────────► debezium_consumer.py ──► Console / debugging  
│  
▼  
postgres_loader.py  
│  
▼  
EmployeeDW  
employees_target

# 3\. Component Responsibilities

| Component                 | Why it is used                                              |
| ------------------------- | ----------------------------------------------------------- |
| PostgreSQL EmployeeDB     | Transactional source database containing employees.         |
| Debezium                  | Captures INSERT, UPDATE and DELETE changes from PostgreSQL. |
| Kafka Connect             | Runs and manages the Debezium connector through REST APIs.  |
| Kafka                     | Buffers and transports CDC events.                          |
| employee.public.employees | CDC topic for the source employees table.                   |
| debezium_consumer.py      | Debugging and inspection of CDC JSON.                       |
| postgres_loader.py        | Applies CDC operations to the target database.              |
| EmployeeDW                | Target database.                                            |
| employees_target          | Target table receiving incremental changes.                 |

# 4\. Why CDC Was Used

A batch pipeline might repeatedly execute SELECT \* and copy all records. CDC instead captures changes at the row/event level. After the initial snapshot, an INSERT produces a create event, an UPDATE produces an update event, and a DELETE produces a delete event.

Traditional batch:  
Source → SELECT \* → copy everything → Target  
<br/>CDC:  
Source change → Debezium → Kafka → Loader → Target  
only the change is propagated

# 5\. Source PostgreSQL

Source database: EmployeeDB. Source table: public.employees.

CREATE TABLE employees (  
id SERIAL PRIMARY KEY,  
first_name VARCHAR(100),  
last_name VARCHAR(100),  
department VARCHAR(100),  
salary NUMERIC(10,2),  
created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP  
);  
<br/>SELECT \* FROM employees ORDER BY id;

# 6\. Debezium and PostgreSQL CDC

Debezium reads PostgreSQL logical change information derived from the transaction/WAL stream. Conceptually, a database change becomes a Debezium event that is published to Kafka.

INSERT / UPDATE / DELETE  
↓  
PostgreSQL transaction  
↓  
WAL / logical decoding  
↓  
Debezium  
↓  
CDC event  
↓  
Kafka

# 7\. Kafka Connect Connector

Connector name: employee-postgres-connector.

Invoke-RestMethod \`  
\-Uri <http://localhost:8083/connectors/employee-postgres-connector/status>

The connector was eventually verified in RUNNING state and its task was also RUNNING.

# 8\. Kafka Topic

The final topic used by the project is employee.public.employees.

docker exec -it kafka kafka-topics \`  
\--bootstrap-server localhost:9092 \`  
\--list  
<br/>docker exec -it kafka kafka-console-consumer \`  
\--bootstrap-server localhost:9092 \`  
\--topic employee.public.employees \`  
\--from-beginning \`  
\--max-messages 20

# 9\. Debezium Event Structure

{  
"before": null,  
"after": {  
"id": 5,  
"first_name": "CDC",  
"last_name": "PipelineTest",  
"department": "Data Engineering",  
"salary": "80000.00"  
},  
"source": {  
"connector": "postgresql",  
"db": "EmployeeDB",  
"schema": "public",  
"table": "employees"  
},  
"op": "c"  
}

| Field  | Meaning                                            |
| ------ | -------------------------------------------------- |
| before | Previous row state when applicable.                |
| after  | New row state when applicable.                     |
| source | Database/table/transaction and connector metadata. |
| op     | Operation type: r, c, u, or d.                     |

# 10\. CDC Operation Codes

| Code | Meaning       | Typical source operation |
| ---- | ------------- | ------------------------ |
| r    | Snapshot/read | Initial snapshot         |
| c    | Create        | INSERT                   |
| u    | Update        | UPDATE                   |
| d    | Delete        | DELETE                   |

# 11\. Snapshot vs Incremental Loading

The project output showed snapshot events with op=r and later incremental events with snapshot=false. This demonstrates that the connector was capturing ongoing changes after the initial snapshot.

# 12\. debezium_consumer.py

This consumer is primarily a diagnostic program. It reads the Kafka topic and prints CDC events so the pipeline can be inspected independently of the target loader.

from kafka import KafkaConsumer  
import json  
<br/>consumer = KafkaConsumer(  
"employee.public.employees",  
bootstrap_servers="localhost:9092",  
auto_offset_reset="earliest",  
enable_auto_commit=True,  
group_id="employee-debug-consumer",  
value_deserializer=lambda x:  
json.loads(x.decode("utf-8")) if x else None  
)  
<br/>for message in consumer:  
print(json.dumps(message.value, indent=2))

# 13\. postgres_loader.py

The loader is the application layer that reads Kafka events, checks op, and applies INSERT, UPDATE, or DELETE to EmployeeDW.public.employees_target.

Kafka event  
↓  
JSON parse  
↓  
Read op  
↓  
c → INSERT  
u → UPDATE  
d → DELETE  
↓  
EmployeeDW.employees_target

# 14\. Target PostgreSQL

CREATE TABLE employees_target (  
id INTEGER PRIMARY KEY,  
first_name VARCHAR(100),  
last_name VARCHAR(100),  
department VARCHAR(100),  
salary NUMERIC(10,2),  
created_at TIMESTAMP  
);  
<br/>SELECT \* FROM employees_target ORDER BY id;

# 15\. INSERT / UPDATE / DELETE Tests

INSERT test:

INSERT INTO employees  
(first_name, last_name, department, salary)  
VALUES  
('CDC', 'PipelineTest', 'Data Engineering', 80000.00);

UPDATE test:

UPDATE employees  
SET salary = 90000  
WHERE id = 5;

DELETE test:

DELETE FROM employees  
WHERE id = 5;

# 16\. Consumer Groups

The debug consumer and the PostgreSQL loader should use different consumer groups so their offsets are independent.

employee-debug-consumer  
employee-postgres-loader

# 17\. Recommended Project Structure

employee-cdc-project/  
├── config/  
│ ├── postgres-source.json  
│ └── postgres-sink.json  
├── consumers/  
│ ├── \__init_\_.py  
│ ├── debezium_consumer.py  
│ └── postgres_loader.py  
├── producers/  
│ └── test_producer.py  
├── sql/  
│ ├── 01_create_source_database.sql  
│ ├── 02_create_source_table.sql  
│ ├── 03_insert_test_data.sql  
│ ├── 04_update_test_data.sql  
│ ├── 05_delete_test_data.sql  
│ └── 06_create_target_table.sql  
├── scripts/  
│ ├── start.ps1  
│ ├── stop.ps1  
│ ├── status.ps1  
│ ├── test_cdc.ps1  
│ └── verify.ps1  
├── tests/  
├── docs/  
├── logs/  
├── .env  
├── .gitignore  
├── requirements.txt  
└── README.md

# 18\. Major Errors Faced and Lessons Learned

| Problem                         | What happened                                                        | Lesson / resolution                                                                             |
| ------------------------------- | -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| PowerShell inside Kafka Bash    | Set-ExecutionPolicy and venv activation syntax failed inside bash.   | Keep Windows PowerShell commands on Windows; run Kafka CLI commands through docker exec.        |
| Kafka consumer no output        | The topic/consumer path needed verification.                         | List topics and consume the exact employee.public.employees topic from the beginning.           |
| Kafka Connect JSON error        | START_OBJECT could not be deserialized as a String for config.       | Correct the REST payload shape and update the connector configuration.                          |
| Target initially empty          | Source/Kafka had data but employees_target had zero rows.            | Debug source → connector → topic → consumer → loader → target.                                  |
| Encoded salary values           | Older events showed TEtA, cnDg, AIGzIA== instead of numeric strings. | Treat as a converter/serialization/deserialization issue and validate before NUMERIC insertion. |
| PySpark initially missing       | ModuleNotFoundError for pyspark.                                     | Install PySpark in the project virtual environment.                                             |
| Java 8 active during Spark work | Spark initialization failed while Java 8 was active.                 | Install/use JDK 17; later Spark 3.5.1 test succeeded.                                           |
| Incorrect JAVA_HOME             | JAVA_HOME was temporarily set to a bin directory.                    | JAVA_HOME must point to the JDK root, not \\bin.                                                |

# 19\. Historical Spark Work

Spark was explored separately. PySpark 3.5.1 was eventually installed and a local SparkSession test succeeded, including spark.range(5).count() returning 5. A winutils.exe warning was displayed on Windows, but the test completed. Spark is intentionally excluded from the current final architecture.

SPARK: 3.5.1  
COUNT: 5  
DONE

# 20\. Medallion Architecture and Monitoring

Medallion architecture (Bronze/Silver/Gold), Prometheus, and Grafana were considered as later enhancements but are intentionally excluded from the current implementation. The current project is a focused CDC integration pipeline.

# 21\. Final Debugging Method

1\. Check PostgreSQL source  
2\. Check Debezium/Kafka Connect status  
3\. Check Kafka topic  
4\. Check raw CDC event  
5\. Check Python consumer  
6\. Check postgres_loader.py  
7\. Check EmployeeDW target

This layered debugging order prevents unrelated components from being changed at the same time and makes failures easier to isolate.

# 22\. What the Project Demonstrates

- PostgreSQL source and target databases
- Debezium PostgreSQL CDC
- Kafka Connect connector management
- Kafka topic/event streaming
- Debezium snapshot and incremental events
- INSERT, UPDATE and DELETE CDC handling
- Python Kafka consumers
- PostgreSQL target loading
- Docker-based infrastructure
- PowerShell/container command separation
- End-to-end CDC testing and troubleshooting

# 23\. Final End-to-End Flow

EmployeeDB.public.employees  
↓  
INSERT / UPDATE / DELETE  
↓  
Debezium  
↓  
Kafka Connect  
↓  
employee.public.employees  
↓  
postgres_loader.py  
↓  
EmployeeDW.public.employees_target

# 24\. Final Project Description

Employee Change Data Capture Pipeline using PostgreSQL, Debezium, Apache Kafka, Kafka Connect and Python. The project captures incremental INSERT, UPDATE and DELETE changes from a PostgreSQL employee source table, streams those changes through Kafka, consumes the CDC events using Python, and applies them to a target PostgreSQL table.

# 25\. Conclusion

The project successfully established the core CDC path and demonstrated the important distinction between initial snapshot data and ongoing incremental changes. The troubleshooting process also established a repeatable method for diagnosing the pipeline layer by layer. Spark, Medallion architecture, and monitoring remain outside the current final scope.