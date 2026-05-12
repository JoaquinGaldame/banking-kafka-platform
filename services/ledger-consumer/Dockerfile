FROM python:3.12-slim

WORKDIR /app

COPY services/ledger-consumer/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY services/ledger-consumer/app.py .

CMD ["python", "-u", "app.py"]