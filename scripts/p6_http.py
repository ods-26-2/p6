import os
import sqlite3
import subprocess
import threading
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse

DB_PATH = os.getenv("P6_DB_PATH", "p6_metadata.db")
RECORDINGS_DIR = Path(os.getenv("P6_RECORDINGS_DIR", "."))
HTTP_HOST = os.getenv("P6_HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("P6_HTTP_PORT", "8080"))

app = FastAPI(
    title="ODS P6 - Media & Replay HTTP API",
    version="1.0.0",
    description="API HTTP para consulta e streaming de gravações locais do P6 (Jetson/Cloud) para o S4.",
)


def _get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _resolve_video_path(file_path: str) -> Path:
    candidate = Path(file_path)
    if candidate.is_file():
        return candidate
    in_dir = RECORDINGS_DIR / file_path
    if in_dir.is_file():
        return in_dir
    fallback = Path("epi.mp4")
    if fallback.is_file():
        return fallback
    raise FileNotFoundError(f"Arquivo de vídeo não encontrado: {file_path}")


def _row_to_dict(row: sqlite3.Row) -> dict:
    keys = row.keys()
    return {
        "recording_id": row["recording_id"],
        "source_id": row["source_id"] if "source_id" in keys else "cam0",
        "description": row["description"] if "description" in keys else "",
        "expected_outcome": row["expected_outcome"] if "expected_outcome" in keys else "",
        "duration_ms": row["duration_ms"] if "duration_ms" in keys else 0,
        "started_at": row["started_at"] if "started_at" in keys else None,
        "ended_at": row["ended_at"] if "ended_at" in keys else None,
        "file_path": row["file_path"] if "file_path" in keys else "",
    }


@app.api_route("/health", methods=["GET", "HEAD"])
def health():
    return {
        "status": "ok",
        "service": "P6",
        "db_path": DB_PATH,
        "http_port": HTTP_PORT,
    }


@app.api_route("/recordings", methods=["GET", "HEAD"])
def list_recordings(
    source_id: Optional[str] = Query(default=None, description="Filtrar por câmera/fonte (ex: cam-epi, cam0)"),
    from_at: Optional[str] = Query(default=None, description="Timestamp ISO-8601 inicial (opcional)"),
    to_at: Optional[str] = Query(default=None, description="Timestamp ISO-8601 final (opcional)"),
):
    """Lista gravações e cenários disponíveis no SQLite do P6."""
    conn = _get_db_connection()
    try:
        cols_info = conn.execute("PRAGMA table_info(scenarios)").fetchall()
        col_names = {c["name"] for c in cols_info}

        query = "SELECT * FROM scenarios WHERE 1=1"
        params = []

        if source_id and "source_id" in col_names:
            query += " AND source_id = ?"
            params.append(source_id)

        if from_at and "ended_at" in col_names:
            query += " AND (ended_at IS NULL OR ended_at >= ?)"
            params.append(from_at)

        if to_at and "started_at" in col_names:
            query += " AND (started_at IS NULL OR started_at <= ?)"
            params.append(to_at)

        rows = conn.execute(query, params).fetchall()
        items = []
        for r in rows:
            item = _row_to_dict(r)
            item["stream_url"] = f"/recordings/{item['recording_id']}/stream"
            items.append(item)

        return {"count": len(items), "recordings": items}
    finally:
        conn.close()


@app.api_route("/recordings/{recording_id}", methods=["GET", "HEAD"])
def get_recording_metadata(recording_id: str):
    """Retorna metadados de uma gravação específica."""
    conn = _get_db_connection()
    try:
        row = conn.execute(
            "SELECT * FROM scenarios WHERE recording_id = ?",
            (recording_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Gravação '{recording_id}' não encontrada.")
        item = _row_to_dict(row)
        item["stream_url"] = f"/recordings/{recording_id}/stream"
        return item
    finally:
        conn.close()


@app.api_route("/recordings/{recording_id}/stream", methods=["GET", "HEAD"])
def stream_recording(
    recording_id: str,
    start_ms: Optional[int] = Query(default=None, ge=0, description="Início do recorte em ms (opcional)"),
    end_ms: Optional[int] = Query(default=None, ge=0, description="Fim do recorte em ms (opcional)"),
):
    """
    Faz streaming HTTP do arquivo MP4 da gravação.
    - Sem start_ms/end_ms: usa FileResponse com suporte nativo a HTTP Range (206 Partial Content / seek).
    - Com start_ms e/ou end_ms: recorta o intervalo sob demanda via ffmpeg sem reencodar (-c copy).
    """
    conn = _get_db_connection()
    try:
        row = conn.execute(
            "SELECT * FROM scenarios WHERE recording_id = ?",
            (recording_id,),
        ).fetchone()
    finally:
        conn.close()

    if not row:
        raise HTTPException(status_code=404, detail=f"Gravação '{recording_id}' não encontrada.")

    try:
        video_path = _resolve_video_path(row["file_path"])
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    # Caso 1: Streaming completo com suporte nativo a HTTP Range (ideal para GStreamer/OpenCV/curl)
    if start_ms is None and end_ms is None:
        return FileResponse(
            path=str(video_path),
            media_type="video/mp4",
            filename=f"{recording_id}.mp4",
        )

    # Caso 2: Recorte por janela temporal (start_ms / end_ms) via ffmpeg stream copy
    if start_ms is not None and end_ms is not None and end_ms <= start_ms:
        raise HTTPException(status_code=400, detail="end_ms deve ser maior que start_ms.")

    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error"]
    if start_ms is not None:
        cmd += ["-ss", f"{start_ms / 1000.0:.3f}"]
    if end_ms is not None:
        cmd += ["-to", f"{end_ms / 1000.0:.3f}"]
    cmd += [
        "-i", str(video_path),
        "-c", "copy",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof",
        "-f", "mp4",
        "pipe:1",
    ]

    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except FileNotFoundError:
        raise HTTPException(
            status_code=500,
            detail="ffmpeg não instalado no ambiente do P6 para recorte temporal.",
        )

    def _iter_stream():
        try:
            assert proc.stdout is not None
            while True:
                chunk = proc.stdout.read(64 * 1024)
                if not chunk:
                    break
                yield chunk
        finally:
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()
            proc.wait()

    return StreamingResponse(
        _iter_stream(),
        media_type="video/mp4",
        headers={"Content-Disposition": f'inline; filename="{recording_id}_clip.mp4"'},
    )


def iniciar_servidor_http_background() -> threading.Thread:
    """Inicia o servidor Uvicorn em thread daemon para não bloquear o listener Kafka."""
    config = uvicorn.Config(
        app,
        host=HTTP_HOST,
        port=HTTP_PORT,
        log_level="info",
        access_log=False,
    )
    server = uvicorn.Server(config)

    thread = threading.Thread(target=server.run, name="p6-http-server", daemon=True)
    thread.start()
    print(f"[P6-HTTP] API HTTP ativa em http://{HTTP_HOST}:{HTTP_PORT}")
    return thread


if __name__ == "__main__":
    uvicorn.run(app, host=HTTP_HOST, port=HTTP_PORT)