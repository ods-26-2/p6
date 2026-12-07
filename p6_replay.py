import os
import cv2
import sqlite3
import uuid
import json
import time
from datetime import datetime, timezone
from confluent_kafka import Producer
from ods_validator import Validator
from kafka_client import criar_produtor

DEFAULT_BROKERS = "34.66.235.91:9093,172.18.4.56:9092,200.17.66.56:9092"
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BROKERS)
producer = criar_produtor()
val = Validator()

estado_execucao = {
    "ativo": False,
    "pausado": False,
    "session_id": None,
    "recording_id": "rec-001",
    "source_id": "cam0",
    "position_ms": 0,
    "duration_ms": 0,
    "speed_factor": 1.0,
    "loop": False,
    "seek_ms": None
}

# Sequencia por sessao (B1/6c): zera em cada ods.session.started. Compartilhada
# pelo motor de replay e pelo listener, para que eventos e replies da mesma
# sessao nunca repitam um numero.
_sequencias = {}


def proxima_sequencia(session_id):
    if not session_id:
        session_id = "sem-sessao"
    valor = _sequencias.get(session_id, 0)
    _sequencias[session_id] = valor + 1
    return valor


def zerar_sequencia(session_id):
    if session_id:
        _sequencias[session_id] = 0


def agora_utc():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def entrega_callback(err, msg):
    if err is not None:
        print(f"[!] Falha na entrega para o Kafka: {err}")


def publicar_evento(topic, schema, session_id, sequence, payload,
                    captured_at=None, source_id="cam0"):
    """Monta o envelope B1 completo e publica no topico.

    Todos os eventos usam o mesmo perfil de envelope; em particular
    ods.session.started precisa levar session_id, schema_version, published_at,
    captured_at e sequence (era o branch especial que quebrava o S4).
    """
    agora = agora_utc()
    envelope = {
        "message_type": "event",
        "message_id": str(uuid.uuid4()),
        "schema": schema,
        "schema_version": "1.0",
        "producer": "P6",
        "source_id": source_id,
        "published_at": agora,
        "captured_at": captured_at if captured_at else agora,
        "session_id": session_id,
        "sequence": sequence,
        "payload": payload
    }
    try:
        val.validate(envelope)
    except Exception as erro:  # noqa: BLE001 - o validador nao deve derrubar o replay
        print(f"[!] Envelope de {schema} rejeitado pelo validador: {erro}")
    producer.produce(
        topic=topic,
        value=json.dumps(envelope).encode("utf-8"),
        callback=entrega_callback
    )
    producer.poll(0)


def publicar_estado(recording_id, session_id, state, position_ms, duration_ms,
                    speed_factor=1.0, loop=False, source_id="cam0"):
    """Publica ods.p6.replay.state imediatamente (mudanca de estado).

    O contrato exige um evento a cada mudanca e a cada 1 s em reproducao. O
    listener chama esta funcao em PAUSE/RESUME/SEEK/SPEED/LOOP/STOP para que o
    S4 reaja sem esperar o proximo tique.
    """
    payload = {
        "recording_id": recording_id,
        "state": state,
        "position_ms": max(0, int(position_ms)),
        "duration_ms": max(0, int(duration_ms)),
        "speed_factor": max(0.1, float(speed_factor)),
        "loop": bool(loop)
    }
    publicar_evento(
        "ods.p6.replay.state",
        "ods.p6.replay.state",
        session_id,
        proxima_sequencia(session_id),
        payload,
        source_id=source_id
    )


def emitir_session_started(recording_id, session_id, source_id, reason="START",
                           previous_session_id=None):
    agora = agora_utc()
    zerar_sequencia(session_id)
    payload_sessao = {
        "mode": "REPLAY",
        "started_at": agora,
        "sources": [source_id],
        "recording_id": recording_id,
        "reason": reason
    }
    if previous_session_id:
        payload_sessao["previous_session_id"] = previous_session_id
    publicar_evento(
        "ods.session.started",
        "ods.session.started",
        session_id,
        proxima_sequencia(session_id),
        payload_sessao,
        captured_at=agora,
        source_id=source_id
    )
    producer.flush()


def _resolver_video(row_video):
    """Arquivo do cenario, com fallbacks para o repositorio/teste."""
    if row_video and row_video[0] and os.path.exists(row_video[0]):
        return row_video[0]
    if os.path.exists("epi.mp4"):
        return "epi.mp4"
    return "gravacao_p6.mp4"


def executar_replay(recording_id="rec-001", speed_factor=1.0, loop=False,
                    headless=True, session_id=None):
    nova_sessao_replay = session_id or str(uuid.uuid4())
    estado_execucao["ativo"] = True
    estado_execucao["pausado"] = False
    estado_execucao["session_id"] = nova_sessao_replay
    estado_execucao["recording_id"] = recording_id
    estado_execucao["position_ms"] = 0
    estado_execucao["speed_factor"] = speed_factor
    estado_execucao["loop"] = loop
    estado_execucao["seek_ms"] = None

    conn = sqlite3.connect(os.getenv("P6_DB_PATH", "p6_metadata.db"))
    cursor = conn.cursor()

    cursor.execute(
        "SELECT file_path, COALESCE(source_id, 'cam0'), COALESCE(duration_ms, 5000) "
        "FROM scenarios WHERE recording_id = ?",
        (recording_id,)
    )
    row_video = cursor.fetchone()
    caminho_video = _resolver_video(row_video)
    source_id = row_video[1] if row_video and row_video[1] else "cam0"
    duracao_banco_ms = max(0, int(row_video[2])) if row_video else 5000
    estado_execucao["source_id"] = source_id

    emitir_session_started(recording_id, nova_sessao_replay, source_id, reason="START")
    print(f"[P6] Sessao REPLAY iniciada ({recording_id}, source={source_id}): "
          f"{nova_sessao_replay}")

    cap = cv2.VideoCapture(caminho_video)
    fps = float(cap.get(cv2.CAP_PROP_FPS) or 30.0)
    if fps <= 0 or fps > 240:
        fps = 30.0
    frames_video = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    if 0 < frames_video < 10_000_000:
        duracao_total_ms = max(0, int((frames_video / fps) * 1000))
    else:
        duracao_total_ms = duracao_banco_ms
    estado_execucao["duration_ms"] = duracao_total_ms
    largura = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or (1920 if source_id == "cam-epi" else 640))
    altura = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or (1080 if source_id == "cam-epi" else 480))
    frame_atual = 0
    # frame_index do contrato: zerado em cada ods.session.started, enquanto
    # frame_atual e a posicao absoluta no arquivo (usada para seek/position).
    frame_index_sessao = 0
    ultimo_envio_estado = time.time()

    while cap.isOpened() and estado_execucao["ativo"]:
        if estado_execucao["seek_ms"] is not None:
            frame_alvo = int((estado_execucao["seek_ms"] / 1000.0) * fps)
            cap.set(cv2.CAP_PROP_POS_FRAMES, frame_alvo)
            frame_atual = frame_alvo
            estado_execucao["position_ms"] = estado_execucao["seek_ms"]
            estado_execucao["seek_ms"] = None
            nova_sessao_replay = estado_execucao["session_id"]
            frame_index_sessao = 0
            publicar_estado(
                recording_id, nova_sessao_replay, "PLAYING",
                estado_execucao["position_ms"], duracao_total_ms,
                estado_execucao["speed_factor"], estado_execucao["loop"], source_id
            )

        if estado_execucao["pausado"]:
            time.sleep(0.2)
            continue

        ret, frame = cap.read()
        if not ret:
            if estado_execucao["loop"]:
                sess_anterior = nova_sessao_replay
                nova_sessao_replay = str(uuid.uuid4())
                estado_execucao["session_id"] = nova_sessao_replay
                frame_index_sessao = 0
                emitir_session_started(
                    recording_id, nova_sessao_replay, source_id,
                    reason="LOOP", previous_session_id=sess_anterior
                )
                cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                frame_atual = 0
                continue
            break

        posicao_ms = int((frame_atual / fps) * 1000)
        estado_execucao["position_ms"] = posicao_ms

        # Base de tempo do replay: captured_at e o relogio de parede do momento
        # do envio. O S4 ancora o relogio de captura no "agora", e um evento do
        # S2 chega com started_at proximo deste instante. position_ms continua
        # sendo a posicao na midia (seek/playback).
        payload_frame = {
            "frame_index": frame_index_sessao,
            "image_width": max(1, largura),
            "image_height": max(1, altura),
            "pixel_format": "BGR",
            "fps": fps,
            "raw": True
        }
        publicar_evento(
            "ods.p4.frame", "ods.p4.frame", nova_sessao_replay,
            proxima_sequencia(nova_sessao_replay), payload_frame,
            captured_at=agora_utc(), source_id=source_id
        )
        frame_index_sessao += 1

        tempo_atual = time.time()
        if tempo_atual - ultimo_envio_estado >= 1.0:
            publicar_estado(
                recording_id, nova_sessao_replay, "PLAYING",
                posicao_ms, duracao_total_ms,
                estado_execucao["speed_factor"], estado_execucao["loop"], source_id
            )
            ultimo_envio_estado = tempo_atual

        vel = max(0.1, float(estado_execucao["speed_factor"]))
        if not headless:
            cv2.imshow('Monitoramento P6 - REPLAY (Q para sair)', frame)
            if cv2.waitKey(max(1, int((1000 / fps) / vel))) & 0xFF == ord('q'):
                break
        else:
            time.sleep(max(0.01, (1.0 / fps) / vel))

        frame_atual += 1

    publicar_estado(
        recording_id, nova_sessao_replay, "STOPPED",
        estado_execucao["position_ms"], duracao_total_ms,
        estado_execucao["speed_factor"], estado_execucao["loop"], source_id
    )
    producer.flush()

    cap.release()
    conn.close()
    if not headless:
        cv2.destroyAllWindows()
    estado_execucao["ativo"] = False
    estado_execucao["pausado"] = False
    print(f"[P6] Replay finalizado ({recording_id}).")


if __name__ == "__main__":
    executar_replay(headless=False)
