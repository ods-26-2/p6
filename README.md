# P6 - Fonte de Replay (ODS TRA-2)

Módulo responsável por armazenar cenários de teste, gravar fluxos de mídia e coordenar a reprodução de gravações e quebras de sessão via Apache Kafka, seguindo os contratos da arquitetura ODS 6c.

## Arquitetura e Conexão (Nuvem)

O serviço encontra-se implantado em contêiner Docker na Google Cloud Platform (GCP), conectado continuamente ao broker Kafka central da disciplina:

- **Broker Kafka (Público):** `200.17.66.56:9093` (rede interna/Jetson: `172.18.4.56:9092`)
- **Tópicos de Entrada (Consumidos pelo P6):**
  - `ods.p6.recordings.query` — Consulta a lista de cenários disponíveis no banco SQLite (`p6_metadata.db`).
  - `ods.p6.replay.command` — Inicia a reprodução de um cenário gravado (`recording_id`) para consumo dos módulos de visão/detecção.
  - `ods.p6.record.command` — Inicia ou encerra a gravação de um novo cenário de fluxo.
- **Tópicos de Saída (Publicados pelo P6):**
  - `ods.p6.recordings.reply` — Retorna os metadados dos cenários disponíveis.
  - Eventos de controle de sessão e frames conforme o contrato ODS 6c.

## Pré-requisitos (Execução Local)

- Python 3.12+
- Dependências listadas em `requirements.txt` (`opencv-python`, `yt-dlp`, `confluent-kafka`, `pydantic`, `pytest`)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Execução Local e Testes

1. **Executar Testes Unitários:**
```bash
pytest test_p6.py
```

2. **Inicializar o Banco de Cenários (opcional — já incluso no repositório):**
```bash
python3 scripts/setup_db.py
```

3. **Gerar Mídia de Mock (opcional — já incluso em `gravacao_p6.mp4`):**
```bash
python3 scripts/p6_mock_captura.py
```

4. **Iniciar o Listener Principal do P6:**
```bash
python3 -u scripts/p6_listener.py
```

5. **Monitorar Eventos no Broker Kafka:**
```bash
python3 verificar_kafka_p6.py
```

## Integração com o S4 (replay entre nuvens)

O S4 roda em outra VM/nuvem e não compartilha o filesystem do P6. O elo é um
bucket GCS com um objeto por cenário: `gs://<bucket>/<recording_id>.mp4`.

```bash
export KAFKA_BOOTSTRAP_SERVERS=34.66.235.91:9093
export P6_GCS_BUCKET=ods-p6-recordings
python3 -u scripts/p6_listener.py
```

No `START` do replay o P6 sobe o MP4 do cenário (se ainda não existir) antes de
publicar `ods.session.started`. O S4 monta o bucket com `gcsfuse` e consome
`ods.session.started` + `ods.p6.replay.state` para tocar o vídeo e gerar os
clipes. Detalhes em `docs/P6-integracao.md` no repositório do S4.

## Deploy com Docker

A imagem já embute o banco SQLite (`p6_metadata.db`) e a mídia padrão (`gravacao_p6.mp4`) para execução autônoma:

```bash
docker build -t ods-p6 .
docker run -d --restart unless-stopped --name p6-service ods-p6
```
## Execução com API HTTP e Volumes Persistentes (Jetson / VM)

Para expor a API HTTP (`8080`) ao S4 e manter as gravações e metadados persistentes:

```bash
docker build -t ods-p6 .
docker run -d --name p6-service --restart unless-stopped \
  -p 8080:8080 \
  -v $(pwd)/recordings:/app/recordings \
  -v $(pwd)/p6_metadata.db:/app/p6_metadata.db \
  -e KAFKA_BOOTSTRAP_SERVERS="34.66.235.91:9093" \
  -e P6_CAPTURE_MODE="kafka" \
  ods-p6

```
