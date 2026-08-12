                 ┌──────────────────────┐
                 │      PostgreSQL      │
                 │      EmployeeDB      │
                 │                      │
                 │      employees       │
                 └──────────┬───────────┘
                            │
                    INSERT / UPDATE
                       / DELETE
                            │
                            ▼
                 ┌──────────────────────┐
                 │       Debezium       │
                 │ PostgreSQL Connector │
                 └──────────┬───────────┘
                            │
                            ▼
                 ┌──────────────────────┐
                 │    Kafka Connect     │
                 │ Source Connector     │
                 └──────────┬───────────┘
                            │
                            ▼
              ┌─────────────────────────────┐
              │          Kafka              │
              │                             │
              │ employee.public.employees   │
              └──────────────┬──────────────┘
                             │
                    ┌────────┴─────────┐
                    │                  │
                    ▼                  ▼
          ┌─────────────────┐  ┌──────────────────┐
          │ debezium_       │  │ postgres_loader  │
          │ consumer.py     │  │      .py         │
          │                 │  │                  │
          │ Read / Debug    │  │ Transform/load   │
          └────────┬────────┘  └────────┬─────────┘
                   │                    │
                   ▼                    ▼
             Console / Logs       EmployeeDW
                                  employees_target