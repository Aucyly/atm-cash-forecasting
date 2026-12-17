"""Только синтетические котировки во временной БД pas_test_*."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.metadata import lineage
from src.processing.fx_publisher import Blocked, publish
from src.quality.fx_rules import read_policy
from src.quality.fx_rules import unit_ok
from src.quality.fx_validator import validate
from src.utils.config import ROOT,load_settings


@pytest.fixture(scope="module")
def fxdb(publish_db):
    with publish_db.begin() as c:
        c.execute(text("""
            INSERT INTO core.dim_calendar(calendar_day)
            SELECT DATE '2020-01-01'+i FROM generate_series(0,730) i
        """))
    return publish_db


@pytest.fixture
def case(fxdb):
    cfg = load_settings().fx
    params = (fxdb,cfg,read_policy())

    def add(code="USD",year=2020,fault="",value="123.4500",status="success"):
        key = f"cbr_{code}_{year}.xml"
        vid = cfg.currencies[code]
        n = {"zero_n":"0","negative_n":"-1"}.get(fault,"100")
        day = date(year,12,31) if year==2020 else date(year,1,10)
        if fault=="year":
            day = date(2019,12,31)
        rows = [dict(day=day,n=int(n),v=Decimal(value))]
        if fault=="empty":
            rows.clear()
        if fault in ("duplicate","rate_conflict","nominal_conflict"):
            rows.append(dict(day=day,n=1 if fault=="nominal_conflict" else int(n),
                             v=Decimal("3") if fault=="rate_conflict" else Decimal(value)))
        if fault=="interval":
            rows.append(dict(day=date(year,1,5),n=1,v=Decimal(2)))
        records = "".join(
            f'<Record Date="{r["day"]:%d.%m.%Y}" Id="{vid}"><Nominal>{r["n"]}</Nominal>'
            f'<Value>{str(r["v"]).replace(".",",")}</Value></Record>' for r in rows)
        xml = (f'<?xml version="1.0" encoding="windows-1251"?><ValCurs ID="{vid}" '
               f'DateRange1="01.01.{year}" DateRange2="31.12.{year}" name="Курс {uuid4().hex}">'
               f'{records}</ValCurs>')
        if fault=="id":
            xml = xml.replace(vid,"R99999")
        if fault=="xml":
            xml = "<broken>"
        if fault=="changed":
            rows[0]["v"] += 1
        if fault in ("day","n","v"):
            rows[0][fault] = None
        with fxdb.begin() as c:
            args = dict(key=key,src=cfg.source_code,schema=cfg.schema_version,data=xml.encode("cp1251"))
            artifact = c.scalar(text("""
                INSERT INTO raw.artifacts(source_code,object_key,schema_version,payload,sha256,media_type)
                VALUES (:src,:key,:schema,:data,encode(sha256(:data),'hex'),'application/xml')
                RETURNING artifact_id
            """),args)
            load = c.scalar(text("""
                INSERT INTO metadata.load_log(source_code,object_key,artifact_id,status,rows_read,rows_written)
                VALUES (:src,:key,:a,:status,:read,:written) RETURNING load_id
            """),dict(**args,a=artifact,status=status,read=len(rows)+int(fault=="read"),
                       written=len(rows)+int(fault=="written")))
            for i,r in enumerate(rows,1):
                c.execute(text("""
                    INSERT INTO staging.fx_rates VALUES (:id,:seq,:code,:day,:n,:v,NULL,true,'[]')
                """),dict(**r,id=load,seq=i,code=None if fault=="code" else code))
        return load

    return params,add


@pytest.mark.parametrize("fault,rule", [
    ("empty","records"),("day","day_present"),("n","nominal_present"),("v","rate_present"),
    ("code","currency_present"),("id","root_id"),("year","dimension"),("year","bounds"),
    ("zero_n","nominal"),("negative_n","nominal"),("duplicate","copies"),
    ("rate_conflict","rate_conflict"),("nominal_conflict","nominal_conflict"),
    ("read","read"),("written","written"),("xml","structure"),("changed","match")])
def test_bad(case,fault,rule):
    params,add = case
    load = add(fault=fault)
    run = validate(*params,[load])[0]
    assert any(r.rule_code==rule and r.status=="fail" for r in run.results)
    with pytest.raises(Blocked):
        publish(*params,[load])


@pytest.mark.parametrize("value",["-1","0","NaN","Infinity","-Infinity"])
def test_bad_amount(case,value):
    params,add = case
    load = add(value=value)
    assert validate(*params,[load])[0].metadata()["decision"]=="blocked"


@pytest.mark.parametrize("status",["skipped","failed"])
def test_status(case,status):
    params,add = case
    load = add(status=status)
    validate(*params,[load])
    with pytest.raises(Blocked):
        publish(*params,[load])


def snapshot(db):
    with db.connect() as c:
        return [c.scalar(text(f"SELECT count(*) FROM {table}")) for table in
                ("metadata.data_quality_log","metadata.data_lineage","core.fx_rates")] + [
            c.execute(text("SELECT sequencename,last_value FROM pg_sequences ORDER BY 1")).all()]


def test_batch(case):
    params,add = case
    db = params[0]
    ids = [add(code,y) for code in ("USD","EUR") for y in (2020,2021)]
    skipped = add(status="skipped")
    before = snapshot(db)
    validate(*params,dry_run=True)
    assert snapshot(db)==before
    with pytest.raises(Blocked):
        publish(*params,ids)
    validate(*params,ids)
    runs = validate(*params)
    assert {r.loads["fx"] for r in runs}==set(ids)
    assert all(r.metadata()["decision"]=="allowed_with_warnings" for r in runs)
    before = snapshot(db)
    assert sum(r["planned"] for r in publish(*params,dry_run=True))==4
    assert snapshot(db)==before
    assert sum(r["added"] for r in publish(*params))==4
    after = snapshot(db)
    assert all(r["lineage_existing"]==5 and not r["added"] for r in publish(*params))
    assert snapshot(db)==after
    with db.connect() as c:
        for run in runs:
            row = c.execute(text("SELECT * FROM mart.mart_operations WHERE operation_id=:id"),
                            dict(id=run.loads["fx"])).one()
            assert row.quality_run_id==run.quality_run_id and row.checks_total==len(run.results)
        assert not c.scalar(text("SELECT checks_total FROM mart.mart_operations WHERE operation_id=:i"),
                            dict(i=skipped))
        assert not c.scalar(text("SELECT count(published_at) FROM core.fx_rates"))
        sql = (ROOT/"database/queries/fx_daily.sql").read_text(encoding="utf-8")
        sql = sql[sql.index("WITH selected"):sql.index("COMMIT;")].replace(":'fx_ids'",":ids")
        grid = c.execute(text(sql),dict(ids=",".join(map(str,ids)))).all()
        assert len(grid)==len({(r.calendar_day,r.currency_code) for r in grid})==1462
        assert all(r.effective_day is None for r in grid if r.calendar_day<date(2020,12,31))
        for r in grid:
            if date(2021,1,1)<=r.calendar_day<date(2021,1,10):
                assert r.effective_day==date(2020,12,31) and r.carried
                assert r.unit_rate==Decimal("1.2345") and r.unknown_publication
            assert not r.effective_day or r.effective_day<=r.calendar_day


def test_versions(case):
    params,add = case
    a,b = add(),add(value="123.46")
    for load in (a,b):
        validate(*params,[load])
        assert publish(*params,[load])[0]["added"]==1
    with pytest.raises(ValueError):
        publish(*params,[a,b])
    with pytest.raises(ValueError):
        validate(*params,[a,b])


def test_interval(case):
    params,add = case
    run = validate(*params,[add(fault="interval")])[0]
    assert run.metadata()["decision"]=="allowed_with_warnings"
    assert next(r.metrics for r in run.results if r.rule_code=="coverage")["max_interval"]==361


@pytest.mark.parametrize("rate,expected", [("0,3333",True),("0,3334",False),("NaN",False)])
def test_unit_precision(rate,expected):
    from defusedxml.ElementTree import fromstring
    record = fromstring(f"<Record><VunitRate>{rate}</VunitRate></Record>")
    assert unit_ok(record,Decimal(3),Decimal(1)) is expected


def test_wrong_hash(case,monkeypatch):
    from src.quality import fx_rules
    params,add = case
    load = add()
    original = fx_rules.inputs
    def corrupted(*args):
        link,rows,dim,_,snapshot = original(*args)
        return link,rows,dim,"0"*64,snapshot
    monkeypatch.setattr(fx_rules,"inputs",corrupted)
    run = validate(*params,[load])[0]
    assert any(r.rule_code=="hash" and r.status=="fail" for r in run.results)
    with pytest.raises(Blocked):
        publish(*params,[load])


@pytest.mark.parametrize("fault",["version","signature","changed","conflict","incomplete"])
def test_gate(case,fault):
    params,add = case
    db,_,policy = params
    load = add()
    validate(*params,[load])
    if fault=="version":
        policy["version"]="2"
    if fault=="signature":
        policy["rules"][0]["title"]="changed"
    with db.begin() as c:
        if fault=="changed":
            c.execute(text("INSERT INTO staging.fx_rates(load_id,row_no,valid,issues) "
                           "VALUES(:id,999,false,'[]')"),dict(id=load))
        if fault=="conflict":
            c.execute(text("INSERT INTO core.fx_rates VALUES('USD','2020-12-31',:id,1,2,NULL)"),
                      dict(id=load))
        if fault=="incomplete":
            c.execute(text("""
              INSERT INTO metadata.data_quality_log(load_id,rule_code,category,failed_count,status,action_taken,details)
              SELECT load_id,rule_code,category,failed_count,status,action_taken,
                     details || jsonb_build_object('quality_run_id','incomplete')
              FROM metadata.data_quality_log WHERE load_id=:id LIMIT 1
            """),dict(id=load))
    with pytest.raises(Blocked):
        publish(*params,[load])


def test_rollback(case,monkeypatch):
    params,add = case
    ids = [add(),add("EUR")]
    validate(*params,ids)
    before = snapshot(params[0])
    original = lineage.register
    def stop(c,edges):
        original(c,edges)
        if edges[0]["load"]==ids[-1]:
            raise RuntimeError()
    monkeypatch.setattr(lineage,"register",stop)
    with pytest.raises(RuntimeError):
        publish(*params,ids)
    assert before[:3]==snapshot(params[0])[:3]


def test_concurrent(case):
    params,add = case
    ids = [add()]
    validate(*params,ids)
    barrier = Barrier(2)
    def start():
        barrier.wait(timeout=10)
        return publish(*params,ids)[0]
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(start) for _ in range(2)]
        results = [f.result(timeout=30) for f in futures]
    assert sorted(r["added"] for r in results)==[0,1]
    assert sorted(r["lineage_added"] for r in results)==[0,5]
