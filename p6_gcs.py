"""Publicacao das gravacoes do P6 em um bucket GCS.

O S4 (em outra VM/nuvem) nao compartilha o filesystem do P6. O elo combinado e
um bucket GCS com um objeto por cenario: ``gs://<bucket>/<recording_id>.mp4``.

Configuracao por ambiente:
  * ``P6_GCS_BUCKET``: nome do bucket. Vazio desliga o upload (demo local).
  * credenciais: Application Default Credentials da service account do P6
    (``GOOGLE_APPLICATION_CREDENTIALS`` ou metadata server do GCP).
"""
import os


def _bucket():
    nome = os.getenv("P6_GCS_BUCKET", "").strip()
    if not nome:
        return None
    from google.cloud import storage  # import tardio: dependencia opcional
    return storage.Client().bucket(nome)


def nome_objeto(recording_id):
    return f"{recording_id}.mp4"


def garantir_no_gcs(recording_id, file_path):
    """Sobe o arquivo do cenario se o bucket estiver configurado.

    Devolve True quando o objeto esta disponivel (acabou de subir ou ja
    existia); False quando o upload esta desligado ou falhou. Falha de GCS nao
    derruba o replay local: o P6 continua funcionando na mesma maquina.
    """
    try:
        bucket = _bucket()
    except Exception as erro:  # noqa: BLE001
        print(f"[P6-GCS] cliente indisponivel: {erro}")
        return False
    if bucket is None:
        return False
    if not file_path or not os.path.isfile(file_path):
        print(f"[P6-GCS] arquivo ausente para {recording_id}: {file_path}")
        return False
    try:
        blob = bucket.blob(nome_objeto(recording_id))
        if blob.exists():
            return True
        blob.upload_from_filename(file_path)
        print(f"[P6-GCS] enviado gs://{bucket.name}/{nome_objeto(recording_id)}")
        return True
    except Exception as erro:  # noqa: BLE001
        print(f"[P6-GCS] falha ao enviar {recording_id}: {erro}")
        return False
