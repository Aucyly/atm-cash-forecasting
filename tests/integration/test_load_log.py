from hashlib import sha256
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.metadata.load_log import LoadStateError, loading, previous_success, skip, start_load, succeed
from src.utils.database import check_connection, transaction


def row(db, load_id):
    with db.connect() as conn:
        return conn.execute(text("SELECT * FROM metadata.load_log WHERE load_id=:id"),
                            {"id": load_id}).mappings().one()


def test_connection(db):
    info = check_connection(db)
    assert info["username"] == "atm_app" and not info["rolsuper"]
    assert info["database"].startswith("pas_test_")


def test_running_visible(db):
    with loading(db, "test", "object") as attempt:
        assert row(db, attempt.load_id)["status"] == "running"


def test_success(db):
    with loading(db, "test", "counters") as a:
        a.rows_read, a.rows_written = 9, 7
    result = row(db, a.load_id)
    assert result["status"] == "success" and result["finished_at"]
    assert (result["rows_read"], result["rows_written"]) == (9, 7)


def test_skip_and_unique_ids(db):
    with loading(db, "test", "duplicate") as a:
        a.skipped = True
    with loading(db, "test", "duplicate") as b:
        b.skipped = True
    assert a.load_id != b.load_id
    assert row(db, a.load_id)["status"] == "skipped"
    assert row(db, b.load_id)["rows_written"] == 0


def test_repeated_finish(db):
    with loading(db, "test", "once") as a:
        pass
    with pytest.raises(LoadStateError), transaction(db) as conn:
        skip(conn, a.load_id)
    assert row(db, a.load_id)["status"] == "success"


def test_rollback_prevents_false_success(db):
    load_id = start_load(db, "test", "atomic")
    with pytest.raises(ValueError), transaction(db) as conn:
        succeed(conn, load_id, 1, 1)
        raise ValueError()
    assert row(db, load_id)["status"] == "running"
    with transaction(db) as conn:
        skip(conn, load_id)


def test_failure_after_rollback(db):
    with pytest.raises(ValueError), loading(db, "test", "rollback") as a:
        a.rows_read = 3
        a.connection.execute(text("""
            INSERT INTO staging.withdrawals(load_id,row_no,valid,issues)
            VALUES (:id,1,true,'[]')
        """), {"id": a.load_id})
        raise ValueError("private_payload")
    result = row(db, a.load_id)
    assert result["status"] == "failed" and result["finished_at"]
    assert result["rows_read"] == 3 and result["rows_written"] == 0
    assert "ValueError" in result["error_message"] and "private_payload" not in result["error_message"]
    with db.connect() as conn:
        assert conn.scalar(text("SELECT count(*) FROM staging.withdrawals WHERE load_id=:id"),
                           {"id": a.load_id}) == 0


def test_database_failure(db):
    with pytest.raises(IntegrityError), loading(db, "test", "constraint") as a:
        a.rows_written = -1
    result = row(db, a.load_id)
    assert result["status"] == "failed"
    assert "23514" in result["error_message"]


def test_data_and_success_visible_together(db):
    with loading(db, "test", "write") as a:
        a.connection.execute(text("""
            INSERT INTO staging.withdrawals(load_id,row_no,valid,issues)
            VALUES (:id,1,true,'[]')
        """), {"id": a.load_id})
        a.rows_read = a.rows_written = 1
        assert row(db, a.load_id)["status"] == "running"
    with db.connect() as conn:
        assert conn.scalar(text("""
            SELECT l.status FROM metadata.load_log l JOIN staging.withdrawals USING (load_id)
            WHERE l.load_id=:id
        """), {"id": a.load_id}) == "success"


def test_previous_version(db):
    key = uuid4().hex
    payload = b"synthetic"
    digest = sha256(payload).hexdigest()
    with transaction(db) as conn:
        artifact_id = conn.scalar(text("""
            INSERT INTO raw.artifacts(source_code,object_key,sha256,media_type,schema_version,payload)
            VALUES ('test',:key,:digest,'text/plain','1',:payload) RETURNING artifact_id
        """), {"key": key, "digest": digest, "payload": payload})
    with loading(db, "test", key) as first:
        assert previous_success(first.connection, "test", key, digest) is None
        first.artifact_id = artifact_id
    with loading(db, "test", key, artifact_id) as repeat:
        assert previous_success(repeat.connection, "test", key, digest) == first.load_id
        assert previous_success(repeat.connection, "test", key, "0"*64) is None
        repeat.skipped = True
    with db.connect() as conn:
        assert previous_success(conn, "test", key, digest) == first.load_id
