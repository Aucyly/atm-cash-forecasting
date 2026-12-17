"""Сохранение точных байтов независимо от последующего разбора."""
from sqlalchemy import Connection, Engine, text

from src.metadata.load_log import LoadStateError, previous_success
from src.utils.database import transaction


def store_original(engine: Engine, load_id: int, source: str, key: str, digest: str,
                   version: str, payload: bytes, media_type: str, *, received_at=None) -> int:
    params = {"source": source, "key": key, "digest": digest}
    with transaction(engine) as conn:
        # Частый повтор не требует передачи большого bytea. Гонку вставок
        # разрешает UNIQUE, после ожидания читаем победившую строку заново.
        find = text("""
            SELECT artifact_id FROM raw.artifacts
            WHERE source_code=:source AND object_key=:key AND sha256=:digest
        """)
        artifact = conn.scalar(find, params)
        if artifact is None:
            artifact = conn.scalar(text("""
                INSERT INTO raw.artifacts
                    (source_code, object_key, sha256, media_type, schema_version, payload, received_at)
                VALUES (:source, :key, :digest, :media, :version, :payload,
                        coalesce(:received, clock_timestamp()))
                ON CONFLICT (source_code, object_key, sha256) DO NOTHING
                RETURNING artifact_id
            """), {**params, "version": version, "payload": payload, "media": media_type,
                   "received": received_at})
            if artifact is None:
                artifact = conn.execute(find, params).scalar_one()
        updated = conn.execute(text("""
            UPDATE metadata.load_log SET artifact_id=:artifact
            WHERE load_id=:id AND status='running' AND artifact_id IS NULL
              AND source_code=:source AND object_key=:key
        """), {**params, "id": load_id, "artifact": artifact})
        if updated.rowcount != 1:
            raise LoadStateError("Не удалось связать попытку с оригиналом")
        return artifact


def already_loaded(conn: Connection, artifact_id: int, source: str, key: str, digest: str) -> bool:
    # При READ COMMITTED следующий запрос видит результат завершившегося конкурента.
    # Блокировка сохраняется до фиксации staging и итогового статуса.
    conn.execute(text("SELECT pg_advisory_xact_lock(CAST(:id AS bigint))"), {"id": artifact_id})
    return previous_success(conn, source, key, digest) is not None
