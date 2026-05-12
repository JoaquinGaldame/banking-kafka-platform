import json
import uuid
import sys
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, KafkaException


DATABASE_URL = "postgresql://argbank:argbank@postgres:5432/argbank"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "ledger-consumer-group",
    "auto.offset.reset": "earliest",
})


def process_approved_transfer(event: dict):
    data = event["data"]

    transfer_id = data["transfer_id"]
    from_account_id = data["from_account_id"]
    to_account_id = data["to_account_id"]
    amount = Decimal(data["amount"])

    print(f"Processing ledger for transfer {transfer_id}", flush=True)

    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM ledger_entries
                WHERE transfer_id = %s
                """,
                (transfer_id,),
            )

            already_processed = cur.fetchone()[0] > 0

            if already_processed:
                print(f"Transfer already processed in ledger: {transfer_id}", flush=True)
                return

            cur.execute(
                """
                SELECT balance
                FROM accounts
                WHERE id = %s
                FOR UPDATE
                """,
                (from_account_id,),
            )

            row = cur.fetchone()

            if row is None:
                raise Exception(f"Source account not found: {from_account_id}", flush=True)

            current_balance = row[0]

            if current_balance < amount:
                cur.execute(
                    """
                    UPDATE transfers
                    SET status = 'FAILED_INSUFFICIENT_FUNDS'
                    WHERE id = %s
                    """,
                    (transfer_id,),
                )

                print(f"Transfer failed due to insufficient funds: {transfer_id}", flush=True)
                return

            cur.execute(
                """
                UPDATE accounts
                SET balance = balance - %s
                WHERE id = %s
                """,
                (amount, from_account_id),
            )

            cur.execute(
                """
                UPDATE accounts
                SET balance = balance + %s
                WHERE id = %s
                """,
                (amount, to_account_id),
            )

            cur.execute(
                """
                INSERT INTO ledger_entries (id, transfer_id, account_id, entry_type, amount)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (uuid.uuid4(), transfer_id, from_account_id, "DEBIT", amount),
            )

            cur.execute(
                """
                INSERT INTO ledger_entries (id, transfer_id, account_id, entry_type, amount)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (uuid.uuid4(), transfer_id, to_account_id, "CREDIT", amount),
            )

            cur.execute(
                """
                UPDATE transfers
                SET status = 'COMPLETED'
                WHERE id = %s
                """,
                (transfer_id,),
            )

            print(f"Transfer completed in ledger: {transfer_id}", flush=True)


def main():
    consumer.subscribe(["bank.transfers.approved"])

    print("Ledger consumer started. Waiting for approved transfers...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"Kafka consumer warning: {msg.error()}")
                continue

            event = json.loads(msg.value().decode("utf-8"))
            process_approved_transfer(event)

    finally:
        consumer.close()


if __name__ == "__main__":
    main()