import base64
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import cv2
import numpy as np

sys.path.append(str(Path(__file__).resolve().parent.parent))
from kafka_client import criar_consumidor

DB_PATH = os.getenv("P6_DB_PATH", "p6_metadata.db")
RECORDINGS_DIR = Path(os.getenv("P6_RECORDINGS_DIR", "recordings"))
CAPTURE_MODE = os.getenv("P6_CAPTURE_MODE", "kafka").strip().lower()
VIDEO_TOPIC = os.getenv("P6_VIDEO_TOPIC", "ods.p4.frame")
AUDIO_TOPIC = os.getenv("P6_AUDIO_TOPIC", "ods.p5.audio")
RTSP_URL_TEMPLATE = os.getenv("P6_RTSP_URL_TEMPLATE", "rtsp://127.0.0.1:8554/{source_id}")
DEVICE_PATH = os.getenv("P6_DEVICE_PATH", "/dev/video0")
DEFAULT_FPS = float(os.getenv("P6_RECORD_FPS", "24.0"))


def agora_utc() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def garantir_schema_sqlite(db_path: str = DB_PATH) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS scenarios (
                recording_id TEXT PRIMARY KEY,
                description TEXT,
                expected_outcome TEXT,
                file_path TEXT,
                source_id TEXT DEFAULT 'cam0',
                duration_ms INTEGER DEFAULT 0,
                started_at TEXT,
                ended_at TEXT
            )
            """
        )
        cols = {row[1] for row in cursor.execute("PRAGMA table_info(scenarios)").fetchall()}
        if "source_id" not in cols:
            cursor.execute("ALTER TABLE scenarios ADD COLUMN source_id TEXT DEFAULT 'cam0'")
        if "duration_ms" not in cols:
            cursor.execute("ALTER TABLE scenarios ADD COLUMN duration_ms INTEGER DEFAULT 0")
        if "started_at" not in cols:
            cursor.execute("ALTER TABLE scenarios ADD COLUMN started_at TEXT")
        if "ended_at" not in cols:
            cursor.execute("ALTER TABLE scenarios ADD COLUMN ended_at TEXT")
        conn.commit()
    finally:
        conn.close()


def _registrar_inicio_db(recording_id: str, description: str, expected_outcome: str, file_path: str, source_id: str, started_at: str) -> None:
    garantir_schema_sqlite()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            """
            INSERT OR REPLACE INTO scenarios
                (recording_id, description, expected_outcome, file_path, source_id, duration_ms, started_at, ended_at)
            VALUES (?, ?, ?, ?, ?, 0, ?, NULL)
            """,
            (recording_id, description, expected_outcome, file_path, source_id, started_at),
        )
        conn.commit()
    finally:
        conn.close()


def _atualizar_primeiro_quadro_db(recording_id: str, first_frame_at: str) -> None:
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute("UPDATE scenarios SET started_at = ? WHERE recording_id = ?", (first_frame_at, recording_id))
        conn.commit()
    finally:
        conn.close()


def _finalizar_registro_db(recording_id: str, ended_at: str, duration_ms: int) -> None:
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE scenarios SET ended_at = ?, duration_ms = ? WHERE recording_id = ?",
            (ended_at, max(0, int(duration_ms)), recording_id),
        )
        conn.commit()
    finally:
        conn.close()


def _extrair_frame_bgr(dados: dict) -> Optional[np.ndarray]:
    payload = dados.get("payload") if isinstance(dados.get("payload"), dict) else dados
    b64_str = payload.get("image_b64") or payload.get("frame_b64") or payload.get("frame") or payload.get("image") or payload.get("data")
    if not b64_str or not isinstance(b64_str, str):
        return None
    if "," in b64_str and b64_str.startswith("data:"):
        b64_str = b64_str.split(",", 1)[1]
    try:
        raw = base64.b64decode(b64_str)
        arr = np.frombuffer(raw, dtype=np.uint8)
        return cv2.imdecode(arr, cv2.IMREAD_COLOR)
    except Exception:
        return None


def _extrair_audio_bytes(dados: dict) -> Optional[bytes]:
    payload = dados.get("payload") if isinstance(dados.get("payload"), dict) else dados
    b64_str = payload.get("audio_b64") or payload.get("chunk_b64") or payload.get("audio") or payload.get("data")
    if not b64_str or not isinstance(b64_str, str):
        return None
    try:
        return base64.b64decode(b64_str)
    except Exception:
        return None


def _gravar_via_ffmpeg_direto(input_args: list[str], output_path: Path, estado_gravacao: dict, recording_id: str) -> int:
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        *input_args,
        "-c:v", "libx264", "-preset", "ultrafast",
        "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
        "-pix_fmt", "yuv420p",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof",
        str(output_path),
    ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    primeiro_frame_registrado = False
    t0 = time.monotonic()
    try:
        while estado_gravacao.get("gravando") and estado_gravacao.get("recording_id") == recording_id:
            if proc.poll() is not None:
                break
            if not primeiro_frame_registrado and output_path.is_file() and output_path.stat().st_size > 0:
                primeiro_frame_registrado = True
                t0 = time.monotonic()
                _atualizar_primeiro_quadro_db(recording_id, agora_utc())
            time.sleep(0.1)
    finally:
        if proc.poll() is None:
            try:
                if proc.stdin:
                    proc.stdin.write(b"q\n")
                    proc.stdin.flush()
                proc.wait(timeout=5)
            except Exception:
                proc.terminate()
                proc.wait(timeout=3)
    return int((time.monotonic() - t0) * 1000)


def _gravar_via_kafka(output_path: Path, source_id: str, estado_gravacao: dict, recording_id: str) -> int:
    group_id = f"grupo-p6-recorder-{uuid.uuid4().hex[:8]}"
    consumidor = criar_consumidor(group_id)
    topicos = [VIDEO_TOPIC] + ([AUDIO_TOPIC] if AUDIO_TOPIC else [])
    consumidor.subscribe(topicos)

    ffmpeg_proc: Optional[subprocess.Popen] = None
    writer_cv: Optional[cv2.VideoWriter] = None
    frames_gravados = 0
    chunks_audio = 0
    t0 = time.monotonic()

    try:
        while estado_gravacao.get("gravando") and estado_gravacao.get("recording_id") == recording_id:
            msg = consumidor.poll(0.1)
            if msg is None or msg.error():
                continue
            try:
                dados = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue

            msg_source = dados.get("source_id") or (dados.get("payload", {}).get("source_id") if isinstance(dados.get("payload"), dict) else None)
            if msg_source and source_id and msg_source != source_id:
                continue

            if msg.topic() == VIDEO_TOPIC:
                frame = _extrair_frame_bgr(dados)
                if frame is None:
                    continue

                if frames_gravados == 0:
                    h, w = frame.shape[:2]
                    t0 = time.monotonic()
                    _atualizar_primeiro_quadro_db(recording_id, agora_utc())
                    if shutil.which("ffmpeg"):
                        cmd = [
                            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                            "-f", "rawvideo", "-pix_fmt", "bgr24", "-s", f"{w}x{h}", "-r", str(DEFAULT_FPS), "-i", "pipe:0",
                            "-c:v", "libx264", "-preset", "ultrafast",
                            "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
                            "-pix_fmt", "yuv420p",
                            "-movflags", "frag_keyframe+empty_moov+default_base_moof",
                            str(output_path),
                        ]
                        ffmpeg_proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                    else:
                        fourcc = cv2.VideoWriter_fourcc(*"mp4v")
                        writer_cv = cv2.VideoWriter(str(output_path), fourcc, DEFAULT_FPS, (w, h))

                if ffmpeg_proc and ffmpeg_proc.stdin:
                    ffmpeg_proc.stdin.write(frame.tobytes())
                elif writer_cv is not None:
                    writer_cv.write(frame)
                frames_gravados += 1

            elif AUDIO_TOPIC and msg.topic() == AUDIO_TOPIC:
                if _extrair_audio_bytes(dados):
                    chunks_audio += 1
    finally:
        consumidor.close()
        if ffmpeg_proc is not None:
            try:
                if ffmpeg_proc.stdin:
                    ffmpeg_proc.stdin.close()
                ffmpeg_proc.wait(timeout=5)
            except Exception:
                ffmpeg_proc.terminate()
        if writer_cv is not None:
            writer_cv.release()

    duracao_real_ms = int((time.monotonic() - t0) * 1000)

    if frames_gravados == 0 and shutil.which("ffmpeg"):
        segundos = max(1, round(duracao_real_ms / 1000))
        subprocess.run(
            [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-f", "lavfi", "-i", f"color=c=black:s=640x360:r=24:d={segundos}",
                "-c:v", "libx264", "-preset", "ultrafast",
                "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
                "-pix_fmt", "yuv420p", "-movflags", "+faststart",
                str(output_path),
            ],
            check=False,
        )
        print(f"[P6-REC] Aviso: 0 frames recebidos de '{VIDEO_TOPIC}'; gerado MP4 sintético de {segundos}s.")

    print(f"[P6-REC] Captura Kafka encerrada ({recording_id}): {frames_gravados} frames, {chunks_audio} áudio, {duracao_real_ms} ms.")
    return duracao_real_ms


def executar_gravacao_real(recording_id: str, description: str, expected_outcome: str, source_id: str, estado_gravacao: dict, started_at: Optional[str] = None) -> None:
    RECORDINGS_DIR.mkdir(parents=True, exist_ok=True)
    output_path = RECORDINGS_DIR / f"{recording_id}.mp4"
    inicio = started_at or agora_utc()

    print(f"[P6-REC] Iniciando gravação '{recording_id}' (mode={CAPTURE_MODE}, source={source_id}) -> {output_path}")
    _registrar_inicio_db(recording_id, description, expected_outcome, str(output_path), source_id, inicio)

    if CAPTURE_MODE == "rtsp":
        duracao_ms = _gravar_via_ffmpeg_direto(["-rtsp_transport", "tcp", "-i", RTSP_URL_TEMPLATE.format(source_id=source_id)], output_path, estado_gravacao, recording_id)
    elif CAPTURE_MODE == "device":
        duracao_ms = _gravar_via_ffmpeg_direto(["-f", "v4l2", "-i", DEVICE_PATH], output_path, estado_gravacao, recording_id)
    else:
        duracao_ms = _gravar_via_kafka(output_path, source_id, estado_gravacao, recording_id)

    _finalizar_registro_db(recording_id, agora_utc(), duracao_ms)
    print(f"[P6-REC] Gravação '{recording_id}' finalizada e indexada ({duracao_ms} ms).")
