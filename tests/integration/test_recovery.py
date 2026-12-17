"""Аварии и гонки только на синтетических попытках в pas_test_*."""
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import Barrier

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.ingestion.artifacts import store_original
from src.metadata import recovery
from src.metadata.load_log import GUARD, LoadStateError, loading, start_load, succeed
from src.metadata.recovery import recover
from src.utils.config import ROOT
from test_load_log import row


def age(db, load):
    with db.begin() as c:
        c.execute(text("UPDATE metadata.load_log SET started_at=clock_timestamp()-interval '2 hours' "
                       "WHERE load_id=:id AND status='running'"), {"id": load})


def disconnect(db, *, original=False, source="synthetic"):
    ids = []

    def prepare(load, conn):
        ids.append(load)
        if original:
            data = b"synthetic"
            store_original(conn, load, source, "private_payload", sha256(data).hexdigest(),
                           "1", data, "text/plain")
        # Закрывается именно захваченное соединение, без воздействия на чужие сессии.
        conn.invalidate()

    with pytest.raises(LoadStateError), loading(db, source, "private_payload", prepare=prepare):
        pytest.fail("Запрещено продолжать работу в новой сессии")
    load, = ids
    assert row(db, load)["status"] == "running"
    age(db, load)
    return load


def test_demo(empty_core_db):
    db = empty_core_db
    assert db.url.database.startswith("pas_test_")
    assert recover(db, 900)["running"] == 0
    lost = disconnect(db, original=True)
    artifact = row(db, lost)["artifact_id"]
    assert artifact is not None

    def show(label):
        print(label, [(i, row(db, i)["status"]) for i in (lost, active.load_id)])

    with loading(db, "synthetic", "active") as active:
        age(db, active.load_id)
        show("before")
        for apply, expected in [(False, 0), (True, 1), (True, 0)]:
            report = recover(db, 900, apply=apply)
            print(report["mode"], {k: report[k] for k in ("running", "active", "candidates", "recovered")})
            show("after")
            assert report["recovered"] == expected and report["active"] == 1
            assert report["candidates"] == (expected if apply else 1)
            assert "private_payload" not in json.dumps(report)
            assert row(db, active.load_id)["status"] == "running"
            assert row(db, lost)["status"] == ("failed" if apply else "running")
        failed = row(db, lost)
        assert failed["artifact_id"] == artifact and failed["rows_written"] == 0
        assert failed["finished_at"] >= failed["started_at"]
        assert failed["error_message"] == recovery.REASON
        print("reason", failed["error_message"])
    assert row(db, active.load_id)["status"] == "success"
    with db.connect() as c:
        assert c.execute(text("""
            SELECT status,error_message,checks_total,quality_run_id,finished_at FROM mart.mart_operations
            WHERE operation='load' AND operation_id=:id
        """), {"id": lost}).one() == ("failed", recovery.REASON, 0, None, failed["finished_at"])
        assert c.scalar(text("SELECT count(*) FROM metadata.data_lineage")) == 0
        assert c.scalar(text("SELECT count(*) FROM metadata.data_quality_log")) == 0
        assert c.scalar(text("SELECT count(*) FROM metadata.load_log")) == 2


def test_legacy_and_recent(publish_db):
    db = publish_db
    legacy = start_load(db, "test", "legacy")
    age(db, legacy)
    assert recover(db, 1, load_id=legacy, apply=True)["ambiguous"] == 1
    assert row(db, legacy)["status"] == "running"
    recent = disconnect(db)
    before = row(db, recent)
    assert recover(db, 86400, load_id=recent, apply=True)["too_new"] == 1
    assert row(db, recent) == before
    assert recover(db, 1, load_id=2**63-1, apply=True)["attempts"][0]["decision"] == "unknown"


@pytest.mark.parametrize("status", ["success", "skipped", "failed"])
def test_terminal(publish_db, status):
    db = publish_db
    with db.begin() as c:
        load = c.scalar(text("INSERT INTO metadata.load_log(source_code,object_key,status) "
                             "VALUES ('test','done',:status) RETURNING load_id"), dict(status=status))
    before = row(db, load)
    assert recover(db, 1, load_id=load, apply=True)["running"] == 0
    assert row(db, load) == before


@pytest.mark.parametrize("table", ["withdrawals", "calendar_days", "fx_rates"])
def test_ambiguous(publish_db, table):
    db = publish_db
    load = disconnect(db)
    with db.begin() as c:
        c.execute(text(f"INSERT INTO staging.{table}(load_id,row_no,valid,issues) "
                       "VALUES (:id,1,true,'[]')"), dict(id=load))
    before = row(db, load)
    assert recover(db, 1, load_id=load, apply=True)["ambiguous"] == 1
    assert row(db, load) == before


def test_busy_row(publish_db):
    db = publish_db
    load = disconnect(db)
    with db.begin() as c:
        c.execute(text("SELECT FROM metadata.load_log WHERE load_id=:id FOR UPDATE"), dict(id=load))
        assert recover(db, 1, load_id=load, apply=True)["ambiguous"] == 1
    assert row(db, load)["status"] == "running"


def test_two_workers(publish_db, monkeypatch):
    db = publish_db
    load = disconnect(db)
    other = disconnect(db)
    inspect = recovery._inspect
    barrier = Barrier(2, timeout=10)
    pids = set()

    def sync(conn, *args):
        pids.add(conn.scalar(text("SELECT pg_backend_pid()")))
        barrier.wait()
        return inspect(conn, *args)

    monkeypatch.setattr(recovery, "_inspect", sync)
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(recover, db, 1, load_id=load, apply=True) for _ in range(2)]
        assert sum(job.result(timeout=15)["recovered"] for job in jobs) == 1
    assert len(pids) == 2 and row(db, load)["status"] == "failed"
    assert row(db, other)["status"] == "running"


def test_two_cli_processes(publish_db):
    name = publish_db.url.database
    if not re.fullmatch(r"pas_test_[0-9a-f]{32}", name):
        pytest.fail("Требуется временная тестовая база")
    load = disconnect(publish_db)
    env = dict(os.environ, DB_HOST="127.0.0.1", DB_NAME=name, PYTHONIOENCODING="utf-8")
    cmd = [sys.executable, "scripts/recover_loads.py", "--apply", "--load-id", str(load)]
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(subprocess.run, cmd, cwd=ROOT, env=env, capture_output=True,
                            encoding="utf-8", timeout=30, check=True) for _ in range(2)]
        reports = [json.loads(job.result().stdout) for job in jobs]
    assert sum(r["recovered"] for r in reports) == 1
    assert row(publish_db, load)["error_message"] == recovery.REASON


def test_completed_during_scan(publish_db, monkeypatch):
    db = publish_db
    load = disconnect(db)
    inspect = recovery._inspect

    def finish(conn, *args):
        with db.begin() as second:
            succeed(second, load, 1, 1)
        return inspect(conn, *args)

    monkeypatch.setattr(recovery, "_inspect", finish)
    report = recover(db, 1, load_id=load, apply=True)
    assert report["recovered"] == 0 and report["attempts"][0]["decision"] == "finished"
    assert row(db, load)["status"] == "success"


def test_session_and_pool(publish_db):
    db = publish_db
    pids = []

    def prepare(load, conn):
        assert row(db, load)["error_message"] == GUARD
        age(db, load)
        assert recover(db, 1, load_id=load, apply=True)["active"] == 1
        with conn.begin():
            pids.append(conn.scalar(text("SELECT pg_backend_pid()")))

    with db.begin() as observer:
        with loading(db, "test", "long", prepare=prepare) as a:
            assert a.connection.scalar(text("SELECT pg_backend_pid()")) == pids[0]
            assert recover(db, 1, load_id=a.load_id, apply=True)["active"] == 1
        assert observer.scalar(text("SELECT pg_try_advisory_xact_lock(CAST(:key AS bigint))"),
                               dict(key=-a.load_id))
    assert db.pool.checkedout() == 0 and row(db, a.load_id)["error_message"] is None


def test_backend_disconnect(publish_db):
    db = publish_db
    assert db.url.database.startswith("pas_test_")
    with pytest.raises(DBAPIError), loading(db, "test", "interrupted") as a:
        age(db, a.load_id)
        a.connection.execute(text("INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) "
                                  "VALUES (:id,1,true,'[]')"), dict(id=a.load_id))
        # Завершаем только собственную сессию временной БД, включая незавершённую транзакцию.
        a.connection.exec_driver_sql("SELECT pg_terminate_backend(pg_backend_pid())")
    assert recover(db, 1, load_id=a.load_id, apply=True)["recovered"] == 1
    assert row(db, a.load_id)["status"] == "failed"
    with db.connect() as c:
        assert c.scalar(text("SELECT count(*) FROM staging.withdrawals WHERE load_id=:id"),
                        dict(id=a.load_id)) == 0


@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("phase", ["before_raw", "before_staging"])
def test_resume_after_reconnect(publish_db, restore, phase):
    db = publish_db
    ids = []
    key = f"reconnect-{phase}-{restore}"
    payload = b"synthetic"

    def prepare(load, conn):
        ids.append(load)
        assert not conn.in_transaction()
        age(db, load)
        old_pid = conn.connection.driver_connection.info.backend_pid
        conn.invalidate()
        if restore:
            assert recover(db, 1, load_id=load, apply=True)["recovered"] == 1
        # То же Python-соединение SQLAlchemy теперь использует новую серверную сессию.
        with conn.begin():
            assert conn.scalar(text("SELECT pg_backend_pid()")) != old_pid
        if phase == "before_raw":
            return store_original(conn, load, "test", key, sha256(payload).hexdigest(),
                                  "1", payload, "text/plain")

    entered = []
    with pytest.raises(LoadStateError), loading(db, "test", key, prepare=prepare) as a:
        entered.append(True)
        a.connection.execute(text("INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) "
                                  "VALUES (:id,1,true,'[]')"), dict(id=a.load_id))
        a.rows_read = a.rows_written = 1
    load, = ids
    result = row(db, load)
    assert result["status"] == ("failed" if restore else "running")
    assert result["error_message"] == (recovery.REASON if restore else GUARD)
    assert not entered and result["artifact_id"] is None
    with db.connect() as c:
        assert not c.scalar(text("SELECT count(*) FROM raw.artifacts WHERE object_key=:key"), dict(key=key))
        assert not c.scalar(text("SELECT count(*) FROM staging.withdrawals WHERE load_id=:id"), dict(id=load))
    if not restore:
        assert recover(db, 1, load_id=load, apply=True)["recovered"] == 1


@pytest.mark.parametrize("status", ["success", "skipped", "failed"])
def test_marker_lifecycle(publish_db, status):
    db = publish_db
    def execute():
        with loading(db, "test", "marker") as a:
            with db.connect() as c:
                assert c.execute(text("SELECT status,error_message FROM mart.mart_operations "
                                      "WHERE operation='load' AND operation_id=:id"),
                                 dict(id=a.load_id)).one() == ("running", GUARD)
            ids.append(a.load_id)
            if status == "failed":
                raise ValueError("synthetic_private_value")
            a.skipped = status == "skipped"

    ids = []
    if status == "failed":
        with pytest.raises(ValueError):
            execute()
    else:
        execute()
    finished = row(db, ids[0])
    assert finished["status"] == status
    if status == "failed":
        assert finished["error_message"] == "Ошибка обработки (ValueError)"
    else:
        assert finished["error_message"] is None


def test_lost_lock_before_commit(publish_db):
    db = publish_db
    with pytest.raises(LoadStateError), loading(db, "test", "unlock") as a:
        a.connection.execute(text("INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) "
                                  "VALUES (:id,1,true,'[]')"), dict(id=a.load_id))
        assert a.connection.scalar(text("SELECT pg_advisory_unlock(CAST(:key AS bigint))"),
                                   dict(key=-a.load_id))
    assert row(db, a.load_id)["status"] == "running"
    with db.connect() as c:
        assert not c.scalar(text("SELECT count(*) FROM staging.withdrawals WHERE load_id=:id"),
                            dict(id=a.load_id))
