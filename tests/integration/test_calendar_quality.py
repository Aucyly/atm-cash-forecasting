"""Календарные версии только в изолированной БД pas_test_*."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.ingestion import calendar_loader as loader
from src.ingestion.http_client import ResponseData
from src.metadata import lineage, quality_log
from src.processing.calendar_publisher import Blocked, publish
from src.quality.calendar_rules import read_policy
from src.quality.calendar_validator import validate
from src.utils.config import load_settings


@pytest.fixture(scope="module")
def calendar_db(publish_db):
    with publish_db.begin() as c:
        c.execute(text("""
            INSERT INTO core.dim_calendar(calendar_day)
            SELECT DATE '2020-01-01'+i FROM generate_series(0,730) i
        """))
    return publish_db


@pytest.fixture
def sample(calendar_db, monkeypatch):
    cfg = replace(load_settings().calendar, source_code=uuid4().hex)
    params = (calendar_db,cfg,read_policy())
    write = loader.write_days

    def add(year=2020, fault="", suffix=b""):
        day = f'"{year}-03-01"'.encode()
        raw = b'{"holidays":[],"nowork":['+day+b'],"preholidays":['+day+b']}'+suffix
        if fault == "array_duplicates":
            raw = raw.replace(b'[]', b'['+day+b','+day+b']')
        response = ResponseData(raw, datetime.now(timezone.utc), 200, "", "")

        def change(attempt, rows):
            if fault == "leap":
                rows.pop(59)
            if fault == "coverage":
                rows.pop(100)
            if fault == "unique_days":
                rows[1]["day"] = rows[0]["day"]
            if fault == "year":
                rows[1]["day"] = rows[1]["day"].replace(year=2019)
            if fault == "flags":
                rows[1]["holidays"] = None
            if fault == "ordinal":
                rows[1]["n"] = 900
            if fault == "nowork":
                rows[1]["nowork"] = True
            write(attempt, rows)
            if fault == "read":
                attempt.rows_read += 1
            if fault == "written":
                attempt.rows_written += 1

        with monkeypatch.context() as m:
            m.setattr(loader, "fetch", lambda *a: response)
            m.setattr(loader, "write_days", change)
            return loader.load_year(calendar_db,cfg,year,None)["load_id"]

    return params,add


def state(db):
    with db.connect() as c:
        return [c.scalar(text(f"SELECT count(*) FROM {table}")) for table in
                ("metadata.data_quality_log","metadata.data_lineage","core.calendar_flags")] + [
            c.execute(text("SELECT sequencename,last_value FROM pg_sequences ORDER BY 1")).all()]


@pytest.mark.parametrize("fault", ["leap","coverage","unique_days","year","flags","ordinal",
                                   "nowork","read","written","array_duplicates","dimension",
                                   "json","hash"])
def test_failed_rule(sample, fault, monkeypatch):
    params,add = sample
    load = add(2022 if fault=="dimension" else 2020, fault)
    if fault in ("hash","json"):
        # CHECK в raw запрещает хранить неверный SHA. Имитируем порчу при чтении.
        from src.quality import calendar_rules
        original = calendar_rules.inputs

        def corrupt(*args):
            link, rows, dim = original(*args)
            changed = {"sha256":"0"*64} if fault=="hash" else {"payload":b'{}'}
            return dict(link, **changed), rows, dim

        monkeypatch.setattr(calendar_rules, "inputs", corrupt)
    run = validate(*params,[load])[0][1]
    assert any(r.rule_code==fault and r.status=="fail" for r in run.results)
    with pytest.raises(Blocked):
        publish(*params,[load])


def test_batch_and_dry_run(sample):
    params,add = sample
    db = params[0]
    loads = [add(),add(2021)]
    skipped = add()
    before = state(db)
    validate(*params,dry_run=True)
    assert state(db)==before
    with pytest.raises(Blocked):
        publish(*params,loads)
    runs = validate(*params)
    assert [r.loads["calendar"] for _,r in runs]==loads
    assert all(r.metadata()["decision"]=="allowed_with_warnings" for _,r in runs)
    with pytest.raises(Blocked):
        publish(*params,[skipped])
    assert validate(*params,[skipped])[0][1].metadata()["decision"]=="blocked"
    before = state(db)
    assert [r["planned"] for r in publish(*params,dry_run=True)]==[366,365]
    assert state(db)==before
    assert [r["added"] for r in publish(*params)]==[366,365]
    before = state(db)
    assert all(r["lineage_existing"]==5 and not r["added"] for r in publish(*params))
    assert state(db)==before
    with db.connect() as c:
        assert c.execute(text("""
          SELECT count(*),count(published_at),count(*) FILTER(WHERE in_nowork AND in_preholidays)
          FROM core.calendar_flags WHERE load_id=ANY(:ids)
        """),dict(ids=loads)).one()==(731,0,2)
        for _,run in runs:
            row = c.execute(text("SELECT * FROM mart.mart_operations WHERE operation_id=:id"),
                            dict(id=run.loads["calendar"])).one()
            assert row.quality_run_id==run.quality_run_id and row.checks_total==len(run.results)
            assert row.quality_loads==run.loads and row.quality_pair_status=="warn"


def test_versions(sample):
    params,add = sample
    first = add()
    validate(*params,[first])
    publish(*params,[first])
    second = add(suffix=b" ")
    with pytest.raises(Blocked):
        publish(*params,[second])
    validate(*params,[second])
    assert publish(*params,[second])[0]["added"]==366
    with pytest.raises(ValueError):
        publish(*params,[first,second])
    with pytest.raises(ValueError):
        validate(*params,[first,second])
    with params[0].connect() as c:
        for i in [first,second]:
            assert c.scalar(text("""
                SELECT count(*) FROM core.dim_calendar d JOIN core.calendar_flags f
                USING(calendar_day) WHERE load_id=:id
            """),dict(id=i))==366


@pytest.mark.parametrize("fault", ["version","signature","changed","conflict","incomplete"])
def test_gate(sample, fault):
    params,add = sample
    db,source,policy = params
    load = add()
    validate(*params,[load])
    if fault=="version":
        policy["version"]="2"
    if fault=="signature":
        policy["rules"][0]["title"]="changed"
    with db.begin() as c:
        if fault=="changed":
            c.execute(text("INSERT INTO staging.calendar_days(load_id,row_no,valid,issues) "
                           "VALUES(:id,999,false,'[]')"),dict(id=load))
        if fault=="conflict":
            c.execute(text("INSERT INTO core.calendar_flags VALUES('2020-01-01',:id,true,true,true,NULL)"),
                      dict(id=load))
        if fault=="incomplete":
            c.execute(text("""
              INSERT INTO metadata.data_quality_log(load_id,rule_code,category,failed_count,status,action_taken,details)
              SELECT load_id,rule_code,category,failed_count,status,action_taken,
                     details || jsonb_build_object('quality_run_id','incomplete')
              FROM metadata.data_quality_log WHERE load_id=:id LIMIT 1
            """), dict(id=load))
    with pytest.raises(Blocked):
        publish(*params,[load])


def test_atomic(sample, monkeypatch):
    params,add = sample
    load = add()
    validate(*params,[load])
    before = state(params[0])
    original = lineage.register

    def stop(c, edges):
        original(c, edges[:1])
        raise RuntimeError()

    monkeypatch.setattr(lineage,"register",stop)
    with pytest.raises(RuntimeError):
        publish(*params,[load])
    assert before[:3]==state(params[0])[:3]


def test_concurrent(sample):
    params,add = sample
    load = add()
    validate(*params,[load])
    barrier = Barrier(2)

    def launch():
        barrier.wait(timeout=10)
        return publish(*params,[load])[0]

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(launch) for _ in range(2)]
        results = [f.result(timeout=30) for f in futures]
    assert sorted(r["added"] for r in results)==[0,366]
    assert sorted(r["lineage_added"] for r in results)==[0,5]


def test_bank_and_calendar(sample):
    from test_data_quality import insert, sample as point, DAY
    from datetime import timedelta
    from src.quality import validator, results

    params,add = sample
    db = params[0]
    src = load_settings().csv
    policy = results.read_policy()
    policy["archive"] = {"train":[DAY,DAY], "test":[DAY,DAY+timedelta(days=41)]}
    with db.begin() as c:
        train = insert(c,src,"train",[point("a"*32,0,1)])
        test = insert(c,src,"test",[point("b"*32,i,1 if i<28 else None) for i in range(42)])
    bank = validator.validate(db,src,policy,train,test)
    load = add()
    cal = validate(*params,[load])[0][1]
    with db.connect() as c:
        assert quality_log.publication_decision(c,bank.loads,policy,src)=="allowed"
        for run in (bank,cal):
            for i in run.loads.values():
                assert c.scalar(text("SELECT quality_run_id FROM mart.mart_operations "
                                     "WHERE operation_id=:id"),dict(id=i))==run.quality_run_id
