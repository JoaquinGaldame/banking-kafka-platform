FROM python:3.12-slim

WORKDIR /app

COPY services/fraud-consumer/requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY services/fraud-consumer/app.py .

CMD ["python", "-u", "app.py"]