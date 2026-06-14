FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py model_loader.py ./

# Model artifacts mounted at runtime: -v ./ml/models:/app/models
ENV MODELS_DIR=/app/models
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379

EXPOSE 8001

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8001", "--workers", "2"]
