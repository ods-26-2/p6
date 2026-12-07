FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    ffmpeg \
    libgl1 \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /app/data /app/recordings && cp -n /app/p6_metadata.db /app/data/p6_metadata.db

EXPOSE 8080

ENV KAFKA_BOOTSTRAP_SERVERS="34.66.235.91:9093"
ENV P6_DB_PATH="/app/data/p6_metadata.db"
ENV P6_RECORDINGS_DIR="/app/recordings"
ENV P6_GCS_BUCKET=""

CMD ["sh", "-c", "cp -n /app/p6_metadata.db /app/data/p6_metadata.db && python3 -u scripts/p6_listener.py"]
