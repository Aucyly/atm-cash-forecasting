from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.ingestion import calendar_loader as loader
from src.ingestion.http_client import ResponseData, FetchError
from src.utils.config import load_settings

DATA = b'{"holidays":["2020-01-01"],"preholidays":["2020-02-29"],"nowork":["2020-02-29"]}'


@pytest.fixture
def run(db, monkeypatch):
    source = replace(load_settings().calendar, source_code=uuid4().hex)

    def fake(payload, url, cfg):
        if isinstance(payload, Exception):
            raise payload
        return ResponseData(payload, datetime.now(timezone.utc), 200, "tag", "")

    monkeypatch.setattr(loader, "fetch", fake)

    def go(payload=DATA, **kw):
        return loader.load_year(db, source, 2020, payload, **kw)
    return go


def inspect_load(db, result):
    with db.connect() as c:
        return c.execute(text("""
            SELECT l.status,l.rows_read,l.rows_written,a.payload,a.sha256,a.received_at,
                   (SELECT count(*) FROM staging.calendar_days d WHERE d.load_id=l.load_id) AS n
            FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id)
            WHERE l.load_id=:id
        """), {"id":result["load_id"]}).one()


def test_versions(db, run):
    first, repeat, changed = run(), run(), run(DATA+b" ")
    assert first["artifact_id"] == repeat["artifact_id"] != changed["artifact_id"]
    assert first["load_id"] != repeat["load_id"]
    row = inspect_load(db, first)
    assert row.payload == DATA and row.sha256 == sha256(DATA).hexdigest()
    assert row.received_at == datetime.fromisoformat(first["received_at"])
    assert row.status == "success" and row.rows_read == 3 and row.n == row.rows_written == 366
    assert inspect_load(db, repeat)[:3] == ("skipped",3,0)
    assert inspect_load(db, repeat).n == 0 and inspect_load(db, changed).n == 366
    with db.connect() as c:
        assert c.execute(text("""
            SELECT in_holidays,in_preholidays,in_nowork,row_no FROM staging.calendar_days
            WHERE load_id=:id AND calendar_day='2020-02-29'
        """), {"id":first["load_id"]}).one() == (False,True,True,60)


@pytest.mark.parametrize("bad", [b'{', b'{}', b'[]', b'\xff'])
def test_bad_original(db, run, bad):
    row = inspect_load(db, run(bad))
    assert row.status == "failed" and row.payload == bad and row.n == 0


@pytest.mark.parametrize("bad", [FetchError("HTTP 404",404), b"<html>error</html>"])
def test_failed_download(db, run, bad):
    row = inspect_load(db, run(bad))
    assert row.status == "failed" and row.payload is None and row.n == 0


def test_rollback_retry(db, run, monkeypatch):
    write = loader.write_days

    def stop(attempt, rows):
        write(attempt, rows[:7])
        raise RuntimeError()

    with monkeypatch.context() as m:
        m.setattr(loader, "write_days", stop)
        failed = run()
    row = inspect_load(db, failed)
    assert row.status == "failed" and row.n == row.rows_written == 0 and row.payload == DATA
    again = run()
    assert again["artifact_id"] == failed["artifact_id"] and again["status"] == "success"


def test_concurrent(run):
    barrier = Barrier(2)

    def start():
        barrier.wait(timeout=10)
        return run()

    with ThreadPoolExecutor(2) as pool:
        tasks = [pool.submit(start) for _ in range(2)]
        a, b = [t.result(timeout=30) for t in tasks]
    assert sorted([a["status"], b["status"]]) == ["skipped","success"]
    assert a["artifact_id"] == b["artifact_id"]


def test_dry_run(run):
    result = run(dry_run=True)
    assert result["status"] == "dry-run" and result["generated"] == 366
    assert result["artifact_id"] is result["load_id"] is None
    assert result["rows_written"] == 0
