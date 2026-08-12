# Employee Auto CDC Project

## Technologies

- PostgreSQL 16
- Apache Kafka
- Debezium
- Kafka Connect
- Kafka UI
- Docker
- Python

---

## Architecture

PostgreSQL

↓

Debezium

↓

Kafka Connect

↓

Apache Kafka

↓

Kafka Consumer


---

## Project Structure

```
employee-cdc-project
```

---

## Start Project

```bash
docker compose up -d
```

---

## Stop Project

```bash
docker compose down
```

---

## Create Connector

```bash
curl ...
```

---

## Verify Topics

```bash
kafka-topics ...
```