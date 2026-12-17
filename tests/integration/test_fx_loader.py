from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.ingestion import fx_loader as fx
from src.ingestion.http_client import ResponseData, FetchError
from src.utils.config import load_settings

DATA = (b'<ValCurs ID="R01235"><Record Date="02.03.2024" Id="R01235">'
        b'<Nominal>100</Nominal><Value>123,4567890123456789012345678901</Value></Record>'
        b'<Record Date="01.03.2024" ID="R01235"><Nominal>1</Nominal><Value>2</Value>'
        b'</Record></ValCurs>')


@pytest.fixture
def run(db,monkeypatch):
    cfg = replace(load_settings().fx,source_code=uuid4().hex)
    def fake(body,url,source):
        if isinstance(body,Exception):
            raise body
        return ResponseData(body,datetime.now(timezone.utc),200,"","")
    monkeypatch.setattr(fx,"fetch",fake)
    return lambda data=DATA, **kw: fx.load_fx(db,cfg,"USD",2024,data,**kw)


def inspect(db,r):
    with db.connect() as c:
        link = c.execute(text("""
            SELECT l.status,l.rows_read,l.rows_written,a.payload,a.sha256,a.received_at
            FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id) WHERE l.load_id=:id
        """),dict(id=r["load_id"])).one()
        rows = c.execute(text("""
            SELECT * FROM staging.fx_rates WHERE load_id=:id ORDER BY row_no
        """),dict(id=r["load_id"])).all()
    return link,rows


def test_versions(db,run):
    first, repeat, changed = run(), run(), run(DATA.replace(b">2<",b">3<"))
    assert first["artifact_id"]==repeat["artifact_id"]!=changed["artifact_id"]
    link,rows = inspect(db,first)
    assert link[:3]==("success",2,2) and link.payload==DATA and link.sha256==sha256(DATA).hexdigest()
    assert link.received_at==datetime.fromisoformat(first["received_at"])
    assert [r.effective_day.day for r in rows]==[2,1]
    assert all(r.published_at is None and r.valid for r in rows)
    assert rows[0].rate_value==Decimal("123.4567890123456789012345678901")
    assert inspect(db,repeat)[0][:3]==("skipped",2,0) and not inspect(db,repeat)[1]
    assert inspect(db,changed)[1][1].rate_value==3


def test_invalid_kept(db,run):
    result = run(DATA.replace(b"01.03",b"02.03").replace(b">2<",b">NaN<"))
    link,rows = inspect(db,result)
    assert link.rows_written==2 and all("duplicate_date" in r.issues for r in rows)
    assert not rows[1].valid and rows[1].rate_value is None and "nonfinite_rate" in rows[1].issues


@pytest.mark.parametrize("body",[b"<ValCurs>", b"<wrong/>"])
def test_malformed(db,run,body):
    link,rows = inspect(db,run(body))
    assert link.status=="failed" and link.payload==body and not rows


@pytest.mark.parametrize("body",[b"<html>error</html>",FetchError("HTTP 404",404)])
def test_no_original(db,run,body):
    link,rows = inspect(db,run(body))
    assert link.status=="failed" and link.payload is None and not rows


def test_retry(db,run,monkeypatch):
    write = fx.write_rates
    def stop(attempt,rows):
        write(attempt,rows[:1])
        raise RuntimeError()
    with monkeypatch.context() as m:
        m.setattr(fx,"write_rates",stop)
        failed = run()
    link, rows = inspect(db,failed)
    assert link.status=="failed" and not rows and link.payload==DATA
    again = run()
    assert failed["artifact_id"]==again["artifact_id"] and again["status"]=="success"


def test_concurrent(run):
    barrier = Barrier(2)
    def start():
        barrier.wait(timeout=10)
        return run()
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(start) for _ in range(2)]
        a,b = [f.result(timeout=30) for f in futures]
    assert sorted([a["status"],b["status"]])==["skipped","success"]
    assert a["artifact_id"]==b["artifact_id"]


def test_dry(db,run):
    def snapshot():
        with db.connect() as c:
            return c.execute(text("SELECT sequencename,last_value FROM pg_sequences ORDER BY 1")).all()
    before = snapshot()
    result = run(dry_run=True)
    assert result["rows_read"]==2 and not result["rows_written"]
    assert result["load_id"] is result["artifact_id"] is None and snapshot()==before
