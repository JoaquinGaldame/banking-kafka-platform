import json
import uuid
import sys
from decimal import Decimal


import psycopg
from confluent_kafka import Consumer, Producer, KafkaException


DATABASE_URL = "postgresql://argbank:argbank@postgres:5432/argbank"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

FRAUD_LIMIT = Decimal("700000")


consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "fraud-consumer-group",
    "auto.offset.reset": "earliest",
})

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
})

def process_transfer(event: dict):
    data = event["data"]

    transfer_id = data["transfer_id"]
    amount = Decimal(data["amount"])

    print(f"Processing transfer {transfer_id} amount={amount}", flush=True)

    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            if amount > FRAUD_LIMIT:
                alert_id = uuid.uuid4()

                cur.execute(
                    """
                    UPDATE transfers
                    SET status = 'REJECTED'
                    WHERE id = %s
                    """,
                    (transfer_id,),
                )

                cur.execute(
                    """
                    INSERT INTO fraud_alerts (id, transfer_id, reason)
                    VALUES (%s, %s, %s)
                    """,
                    (
                        alert_id,
                        transfer_id,
                        f"Transfer amount {amount} exceeds fraud limit {FRAUD_LIMIT}",
                    ),
                )

                print(f"Transfer rejected by fraud rules: {transfer_id}", flush=True)

            else:
                cur.execute(
                    """
                    UPDATE transfers
                    SET status = 'APPROVED'
                    WHERE id = %s
                    """,
                    (transfer_id,),
                )

                approved_event = {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "transfer.approved",
                    "data": data,
                }

                producer.produce(
                    topic="bank.transfers.approved",
                    key=transfer_id,
                    value=json.dumps(approved_event).encode("utf-8"),
                )

                producer.flush()

                print(f"Transfer approved: {transfer_id}", flush=True)


def main():
    consumer.subscribe(["bank.transfers.created"])

    print("Fraud consumer started. Waiting for messages...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"Kafka consumer warning: {msg.error()}")
                continue

            event = json.loads(msg.value().decode("utf-8"))
            process_transfer(event)

    finally:
        consumer.close()


if __name__ == "__main__":
    main()