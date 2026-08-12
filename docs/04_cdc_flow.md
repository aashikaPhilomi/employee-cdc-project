                     SOURCE
                       │
                       ▼
              ┌────────────────┐
              │   PostgreSQL   │
              │   EmployeeDB   │
              └───────┬────────┘
                      │
             WAL / Logical Decoding
                      │
                      ▼
              ┌────────────────┐
              │    Debezium    │
              └───────┬────────┘
                      │
                      ▼
              ┌────────────────┐
              │ Kafka Connect  │
              └───────┬────────┘
                      │
                      ▼
              ┌────────────────┐
              │     Kafka      │
              │                │
              │ employee.      │
              │ public.        │
              │ employees      │
              └───────┬────────┘
                      │
                      ▼
             ┌──────────────────┐
             │ postgres_loader  │
             │                  │
             │ Read CDC event   │
             │ Identify op      │
             │ Apply operation  │
             └────────┬─────────┘
                      │
                      ▼
              ┌────────────────┐
              │   EmployeeDW   │
              │                │
              │ employees_     │
              │ target         │
              └────────────────┘