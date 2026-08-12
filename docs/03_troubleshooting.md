Kafka Connect Restarting

Reason

CONNECT_REST_ADVERTISED_HOST_NAME missing

Solution

CONNECT_REST_ADVERTISED_HOST_NAME=kafka-connect


Broker not found

Reason

Wrong advertised listeners

Solution

INTERNAL://kafka:29092
EXTERNAL://localhost:9092

Connector won't start

Reason

Publication missing

Solution

CREATE PUBLICATION ...