FROM python:3.12-slim

WORKDIR /app

COPY services/metrics-consumer/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY services/metrics-consumer/app.py .

CMD ["python", "-u", "app.py"]