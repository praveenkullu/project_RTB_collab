FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas.py avazu_producer.py talkingdata_producer.py ./

# Default: avazu producer. Override with: docker run ... python talkingdata_producer.py
CMD ["python", "avazu_producer.py", "--loop"]
