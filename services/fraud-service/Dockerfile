FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py rules.py ensemble.py ./

ENV MODELS_DIR=/app/models
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
ENV FRAUD_SCORE_THRESHOLD=0.7
ENV FRAUD_WEIGHT_RULES=0.4
ENV FRAUD_WEIGHT_ANOMALY=0.25
ENV FRAUD_WEIGHT_SUPERVISED=0.35

EXPOSE 8002

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8002", "--workers", "2"]
