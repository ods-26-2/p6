import os
import sqlite3


def setup_banco():
    # Conecta ao banco local do P6
    conn = sqlite3.connect("p6_metadata.db")
    cursor = conn.cursor()

    # Tabela de cenarios com os campos do contrato + os usados pelo replay.
    cursor.execute('''
    CREATE TABLE IF NOT EXISTS scenarios (
        recording_id TEXT PRIMARY KEY,
        description TEXT NOT NULL,
        expected_outcome TEXT NOT NULL,
        file_path TEXT NOT NULL,
        source_id TEXT DEFAULT 'cam0',
        duration_ms INTEGER DEFAULT 5000
    )
    ''')
    # Bancos antigos (criados antes do replay) nao tem as colunas novas.
    colunas = {linha[1] for linha in cursor.execute("PRAGMA table_info(scenarios)")}
    if "source_id" not in colunas:
        cursor.execute("ALTER TABLE scenarios ADD COLUMN source_id TEXT DEFAULT 'cam0'")
    if "duration_ms" not in colunas:
        cursor.execute("ALTER TABLE scenarios ADD COLUMN duration_ms INTEGER DEFAULT 5000")

    arquivo = "epi.mp4" if os.path.exists("epi.mp4") else "videos/rec-001.mp4"
    cursor.execute('''
    INSERT OR IGNORE INTO scenarios
        (recording_id, description, expected_outcome, file_path, source_id, duration_ms)
    VALUES (
        'rec-001',
        'Pessoa não autorizada entra na zona restrita (cam0)',
        'Espera-se ods.s2.event de invasao e ods.s3.alert ALTO',
        ?,
        'cam0',
        5000
    )
    ''', (arquivo,))

    conn.commit()
    conn.close()
    print("Banco de cenários pronto e populado!")


if __name__ == "__main__":
    setup_banco()
