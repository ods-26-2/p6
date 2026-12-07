# ODS - Módulo P6 (Gravação e Replay)

## Execução com API HTTP e Volumes Persistentes (Jetson / VM)

Para expor a API HTTP (`8080`) ao S4 e manter as gravações e o banco SQLite persistentes:

```bash
mkdir -p data recordings
docker build -t ods-p6 .
docker run -d --name p6-service --restart unless-stopped \
  -p 8080:8080 \
  -v $(pwd)/recordings:/app/recordings \
  -v $(pwd)/data:/app/data \
  -e KAFKA_BOOTSTRAP_SERVERS="34.66.235.91:9093" \
  -e P6_CAPTURE_MODE="kafka" \
  ods-p6
