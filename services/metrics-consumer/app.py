import json
from decimal import Decimal

from confluent_kafka import Consumer, KafkaException
from prometheus_client import Counter, Gauge, start_http_server


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

TRANSFERS_CREATED = Counter(
    "argbank_transfers_created_total",
    "Total created transfers"
)

TRANSFERS_APPROVED = Counter(
    "argbank_transfers_approved_total",
    "Total approved transfers"
)

TRANSFER_AMOUNT_TOTAL = Counter(
    "argbank_transfer_amount_total",
    "Total amount of created transfers"
)

LAST_TRANSFER_AMOUNT = Gauge(
    "argbank_last_transfer_amount",
    "Last transfer amount"
)


consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "metrics-consumer-group",
    "auto.offset.reset": "earliest",
})


def process_event(event: dict):
    event_type = event.get("event_type")
    data = event.get("data", {})

    if event_type == "transfer.created":
        amount = Decimal(data["amount"])

        TRANSFERS_CREATED.inc()
        TRANSFER_AMOUNT_TOTAL.inc(float(amount))
        LAST_TRANSFER_AMOUNT.set(float(amount))

        print(f"Metric updated: transfer.created amount={amount}", flush=True)

    elif event_type == "transfer.approved":
        TRANSFERS_APPROVED.inc()

        print("Metric updated: transfer.approved", flush=True)


def main():
    start_http_server(8001)

    consumer.subscribe([
        "bank.transfers.created",
        "bank.transfers.approved",
    ])

    print("Metrics consumer started on port 8001", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"Kafka consumer warning: {msg.error()}", flush=True)
                continue

            event = json.loads(msg.value().decode("utf-8"))
            process_event(event)

    finally:
        consumer.close()


if __name__ == "__main__":
    main()