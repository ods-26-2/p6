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

EXPOSE 8080

ENV KAFKA_BOOTSTRAP_SERVERS="34.66.235.91:9093"
# Bucket GCS usado como elo opcional com o S4 na nuvem. Vazio desliga o upload.
ENV P6_GCS_BUCKET=""

CMD ["python3", "-u", "scripts/p6_listener.py"]
