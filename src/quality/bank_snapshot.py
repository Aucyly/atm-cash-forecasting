"""Потоковый отпечаток одной загрузки в снимке транзакции вызывающего кода."""
import hashlib

from sqlalchemy import text

from src.quality.results import json_bytes

VERSION = "withdrawals/1"
BATCH_SIZE = 4096

HEADER = text("""
    SELECT l.load_id, l.source_code, l.object_key, l.status, l.artifact_id,
           l.rows_read, l.rows_written, a.source_code AS origin, a.object_key AS filename,
           a.schema_version, a.media_type, a.received_at AT TIME ZONE 'UTC' AS received_utc,
           a.sha256 AS stored_sha256, encode(sha256(a.payload),'hex') AS actual_sha256
    FROM metadata.load_log l LEFT JOIN raw.artifacts a USING (artifact_id)
    WHERE l.load_id=:id
""")

# Фиксированные позиции и типы. numeric и jsonb читаем текстом без перехода через float.
ROWS = text("""
    SELECT load_id, row_no, split, atm_id,
           CASE WHEN isfinite(value_day) THEN to_char(value_day, 'YYYY-MM-DD AD')
                ELSE value_day::text END,
           target::text, target_missing, valid, issues::text
    FROM staging.withdrawals WHERE load_id=:id ORDER BY row_no
""")


def snapshot(conn, load_id, *, batch_size=BATCH_SIZE):
    if batch_size < 1:
        raise ValueError("Размер пакета должен быть положительным")
    params = {"id": load_id}
    header = dict(conn.execute(HEADER, params).mappings().one())
    # JSON экранирует переводы строк внутри значений. Границы пакетов в хеш не входят.
    state = hashlib.sha256(json_bytes([VERSION, header]) + b"\n")
    count = 0
    with conn.execute(ROWS.execution_options(yield_per=batch_size), params) as rows:
        for row in rows:
            state.update(json_bytes(tuple(row)))
            state.update(b"\n")
            count += 1
    return dict(algorithm="SHA-256", version=VERSION, load_id=load_id,
                rows=count, digest=state.hexdigest())
