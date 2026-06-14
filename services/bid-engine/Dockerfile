FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends librdkafka-dev gcc curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py decision_logic.py db_logger.py ./

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092
ENV CTR_SERVICE_URL=http://ctr-service:8001
ENV FRAUD_SERVICE_URL=http://fraud-service:8002
ENV POSTGRES_HOST=postgres
ENV POSTGRES_PORT=5432
ENV POSTGRES_DB=rtb
ENV POSTGRES_USER=rtb
ENV POSTGRES_PASSWORD=rtb_password
ENV SERVICE_TIMEOUT_MS=200

EXPOSE 8003

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8003", "--workers", "1"]
