import json
import uuid
from decimal import Decimal
from datetime import datetime

import psycopg
from fastapi import FastAPI
from pydantic import BaseModel, Field
from confluent_kafka import Producer


DATABASE_URL = "postgresql://argbank:argbank@postgres:5432/argbank"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

app = FastAPI(title="ArgBank Banking API")

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
})


class CreateAccountRequest(BaseModel):
    owner_name: str
    cbu: str
    initial_balance: Decimal = Field(default=0, ge=0)


class CreateTransferRequest(BaseModel):
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    amount: Decimal = Field(gt=0)
    currency: str = "ARS"


@app.get("/health")
def health():
    return {"status": "ok", "service": "banking-api"}


@app.post("/accounts")
def create_account(request: CreateAccountRequest):
    account_id = uuid.uuid4()

    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO accounts (id, owner_name, cbu, balance)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    account_id,
                    request.owner_name,
                    request.cbu,
                    request.initial_balance,
                ),
            )

    return {
        "id": str(account_id),
        "owner_name": request.owner_name,
        "cbu": request.cbu,
        "balance": str(request.initial_balance),
    }

@app.get("/accounts")
def get_accounts():
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, owner_name, cbu, balance, created_at
                FROM accounts
                ORDER BY created_at DESC
                """
            )

            rows = cur.fetchall()

    return [
        {
            "id": str(row[0]),
            "owner_name": row[1],
            "cbu": row[2],
            "balance": str(row[3]),
            "created_at": row[4].isoformat(),
        }
        for row in rows
    ]


@app.post("/transfers")
def create_transfer(request: CreateTransferRequest):
    transfer_id = uuid.uuid4()

    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO transfers (
                    id,
                    from_account_id,
                    to_account_id,
                    amount,
                    currency,
                    status
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    transfer_id,
                    request.from_account_id,
                    request.to_account_id,
                    request.amount,
                    request.currency,
                    "PENDING",
                ),
            )

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "transfer.created",
        "occurred_at": datetime.utcnow().isoformat(),
        "data": {
            "transfer_id": str(transfer_id),
            "from_account_id": str(request.from_account_id),
            "to_account_id": str(request.to_account_id),
            "amount": str(request.amount),
            "currency": request.currency,
        },
    }

    producer.produce(
        topic="bank.transfers.created",
        key=str(transfer_id),
        value=json.dumps(event).encode("utf-8"),
    )

    producer.flush()

    return {
        "transfer_id": str(transfer_id),
        "status": "PENDING",
        "event_published": True,
    }

@app.get("/transfers")
def get_transfers():
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, from_account_id, to_account_id, amount, currency, status, created_at
                FROM transfers
                ORDER BY created_at DESC
                """
            )

            rows = cur.fetchall()

    return [
        {
            "id": str(row[0]),
            "from_account_id": str(row[1]),
            "to_account_id": str(row[2]),
            "amount": str(row[3]),
            "currency": row[4],
            "status": row[5],
            "created_at": row[6].isoformat(),
        }
        for row in rows
    ]