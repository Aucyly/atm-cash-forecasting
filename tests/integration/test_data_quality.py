"""Синтетические проверки только в fixture db с отдельной базой pas_test_*."""
from dataclasses import replace
from datetime import date, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.metadata import quality_log
from src.quality.results import read_policy
from src.quality.validator import validate
from src.utils.config import load_settings

DAY = date(2020, 1, 1)


def sample(atm, i, amount):
    return dict(atm=atm, day=DAY+timedelta(days=i), amount=amount, missing=amount is None,
                valid=True, issues="[]")


def insert(conn, source, split, data, mismatch=False):
    key = source.keys[split]
    params = dict(source=source.source_code, key=key, payload=uuid4().bytes)
    artifact = conn.scalar(text("""
        INSERT INTO raw.artifacts(source_code,object_key,sha256,media_type,schema_version,payload)
        VALUES (:source,:key,encode(sha256(:payload),'hex'),'text/csv','1',:payload)
        RETURNING artifact_id
    """), params)
    load = conn.scalar(text("""
        INSERT INTO metadata.load_log(source_code,object_key,status,artifact_id,rows_read,rows_written)
        VALUES (:source,:key,'success',:artifact,:n,:written) RETURNING load_id
    """), dict(**params, artifact=artifact, n=len(data), written=len(data)+int(mismatch)))
    conn.execute(text("""
        INSERT INTO staging.withdrawals(load_id,row_no,split,atm_id,value_day,target,target_missing,valid,issues)
        VALUES (:load,:n,:split,:atm,:day,:amount,:missing,:valid,CAST(:issues AS jsonb))
    """), [dict(load=load,n=i,split=split) | row for i,row in enumerate(data,1)])
    return load


@pytest.fixture
def case(db):
    source = replace(load_settings().csv, source_code=uuid4().hex)
    policy = read_policy()
    policy["archive"] = {"train": [DAY, DAY+timedelta(days=5)],
                         "test": [DAY, DAY+timedelta(days=41)]}
    train = [sample("a"*32, i, i) for i in range(6)]
    test = [sample("b"*32, i, i if i < 28 else None) for i in range(42)]

    def create(mismatch=False):
        with db.begin() as conn:
            return dict(train=insert(conn, source, "train", train, mismatch),
                        test=insert(conn, source, "test", test))

    return source, policy, train, test, create


def get(run, code, scope="train"):
    return next(r for r in run.results if (r.rule_code,r.scope)==(code,scope))


def gate(db, ids, policy, source):
    with db.connect() as conn:
        return quality_log.publication_decision(conn, ids, policy, source)


def count(db, ids):
    with db.connect() as conn:
        return conn.scalar(text("SELECT count(*) FROM metadata.data_quality_log "
                                "WHERE load_id IN (:train,:test)"), ids)


def test_control(db, case):
    source, policy, _, _, create = case
    ids = create()
    assert gate(db, ids, policy, source) == "blocked"
    run = validate(db, source, policy)
    assert run.loads == ids and all(r.status=="pass" for r in run.results)
    assert get(run,"horizon_known","test").metrics["expected_missing"] == 14
    assert get(run,"amounts").metrics["zeros"] == 1
    assert count(db,ids) == len(run.results) == 68
    assert gate(db,ids,policy,source) == "allowed"


@pytest.mark.parametrize("changes,code", [
    ({"atm":None},"atm_null"), ({"atm":""},"atm_blank"), ({"atm":"  "},"atm_blank"),
    ({"day":None},"day_null"), ({"amount":None,"missing":True},"unexpected"),
    ({"amount":None,"valid":False,"issues":'["invalid_target"]'},"bad_target"),
    ({"day":None,"valid":False,"issues":'["invalid_value_day"]'},"bad_day"),
    ({"atm":None,"valid":False,"issues":'["invalid_atm_id"]'},"bad_id"),
    ({"amount":-1},"negative"), ({"amount":"NaN"},"special"), ({"amount":"Infinity"},"special"),
    ({"amount":"-Infinity"},"special"), ({"split":"other"},"split_invalid"),
    ({"split":"test"},"split_mismatch"), ({"missing":True},"inconsistent"),
    ({"day":DAY-timedelta(days=1)},"outside"),
])
def test_bad_row(db,case,changes,code):
    source, policy, train, _, create = case
    train[2].update(changes)
    ids = create()
    run = validate(db,source,policy)
    assert get(run,code).status=="fail"
    assert count(db,ids)==68 and gate(db,ids,policy,source)=="blocked"


@pytest.mark.parametrize("conflict",[True,False])
def test_duplicates(db,case,conflict):
    source,policy,train,_,create=case
    train.append(train[2] | ({"amount":12} if conflict else {}))
    create()
    run=validate(db,source,policy)
    assert get(run,"dup_key").metrics["extra_rows"]==1
    assert get(run,"dup_full").failed_count==int(not conflict)
    assert get(run,"conflict").failed_count==int(conflict)
    assert get(run,"gaps").failed_count==0


def test_gaps_warn(db,case):
    source,policy,train,_,create=case
    train[:]=[train[i] for i in (0,3,5)]
    ids=create()
    run=validate(db,source,policy)
    gaps=get(run,"gaps")
    assert gaps.failed_count==3 and gaps.metrics==dict(longest=2,intervals=2,affected=1)
    assert gate(db,ids,policy,source)=="allowed_with_warnings"


@pytest.mark.parametrize("index,change,code", [
    (28,1,"horizon_known"), (27,None,"unexpected"), (32,"remove","horizon_dates"),
    (35,9,"horizon_known"), (9,None,"unexpected"), (12,"remove","short_window")
])
def test_periods(db,case,index,change,code):
    source,policy,_,test,create=case
    if change=="remove":
        del test[index]
    else:
        test[index].update(amount=change,missing=change is None)
    create()
    run=validate(db,source,policy)
    assert get(run,code,"test").failed_count==1


def test_no_window(db,case):
    source,policy,_,test,create=case
    del test[:28]
    create()
    run=validate(db,source,policy)
    assert get(run,"empty_window","test").status=="warn"
    assert get(run,"history","test").status=="fail"


def test_individual_starts(db,case):
    source,policy,_,test,create=case
    test.extend(sample("c"*32,i,i if i<26 else None) for i in range(40))
    create()
    run=validate(db,source,policy)
    assert len({d["start_day"] for d in run.periods})==2
    assert get(run,"horizon_dates","test").status=="pass"
    assert get(run,"short_window","test").failed_count==1


def test_overlap(db,case):
    source,policy,train,test,create=case
    for row in train:
        row["atm"]=test[0]["atm"]
    ids=create()
    run=validate(db,source,policy)
    assert get(run,"overlap","pair").failed_count==1
    assert run.metadata()["counts"]["fail"]==1 and gate(db,ids,policy,source)=="blocked"


def test_counters(db,case):
    source,policy,_,_,create=case
    create(True)
    run=validate(db,source,policy)
    assert get(run,"written_ok").status==get(run,"read_ok").status=="fail"


def test_dry(db,case):
    source,policy,_,_,create=case
    ids=create()
    run=validate(db,source,policy,dry_run=True)
    assert run.dry_run and not count(db,ids)
    assert gate(db,ids,policy,source)=="blocked"


def test_repeat_and_version(db,case):
    source,policy,_,_,create=case
    ids=create()
    first=validate(db,source,policy)
    second=validate(db,source,policy)
    assert first.quality_run_id!=second.quality_run_id and count(db,ids)==136
    with db.connect() as conn:
        run_id, results=quality_log.latest_complete(conn,ids,policy,source)
    assert run_id==second.quality_run_id and len(results)==68
    assert gate(db,ids,policy | {"version":"next"},source)=="blocked"
    assert gate(db,ids,policy | {"window":7},source)=="blocked"
    assert gate(db,create(),policy,source)=="blocked"


def test_technical_error(db,case,monkeypatch):
    source,policy,_,_,create=case
    ids=create()
    save=quality_log.save
    def crash(conn,run,policy):
        save(conn,run,policy)
        conn.execute(text("SELECT 1/0"))
    monkeypatch.setattr(quality_log,"save",crash)
    with pytest.raises(DBAPIError):
        validate(db,source,policy)
    assert count(db,ids)==0 and gate(db,ids,policy,source)=="blocked"


def test_missing_critical_rule(db,case,monkeypatch):
    source,policy,_,_,create=case
    ids=create()
    save=quality_log.save

    def incomplete(conn,run,policy):
        run.results.pop(0)
        save(conn,run,policy)

    monkeypatch.setattr(quality_log,"save",incomplete)
    with pytest.raises(ValueError):
        validate(db,source,policy)
    assert not count(db,ids) and gate(db,ids,policy,source)=="blocked"


def test_unprocessed_version(db,case):
    source,policy,_,_,create=case
    ids=create()
    with db.begin() as conn:
        conn.execute(text("""
            INSERT INTO raw.artifacts(source_code,object_key,sha256,media_type,schema_version,payload)
            VALUES (:source,:key,encode(sha256(:payload),'hex'),'text/csv','1',:payload)
        """),dict(source=source.source_code,key=source.keys["test"],payload=b"new"))
    run=validate(db,source,policy)
    assert get(run,"newer","test").status=="warn"
    assert gate(db,ids,policy,source)=="allowed_with_warnings"


def test_skip_not_selected(db,case):
    source,policy,_,_,create=case
    ids=create()
    with db.begin() as conn:
        skipped=conn.scalar(text("""
            INSERT INTO metadata.load_log(source_code,object_key,status)
            VALUES (:source,:key,'skipped') RETURNING load_id
        """),dict(source=source.source_code,key=source.keys["train"]))
    assert validate(db,source,policy,dry_run=True).loads==ids
    with pytest.raises(ValueError):
        validate(db,source,policy,skipped,ids["test"])
    assert not count(db,ids)


def test_bounds(db,case):
    source,policy,train,_,create=case
    train.pop()
    create()
    run=validate(db,source,policy)
    assert get(run,"bounds_ok").status=="fail"
    assert get(run,"outside").status=="pass"


def operation(db, operation_id, kind="load"):
    with db.connect() as conn:
        return conn.execute(text("""
            SELECT * FROM mart.mart_operations
            WHERE operation = :kind AND operation_id = :id
        """), {"kind": kind, "id": operation_id}).mappings().one()


@pytest.mark.parametrize("status", ["success", "skipped", "failed", "running"])
def test_operation_without_control(db, status):
    with db.begin() as conn:
        key = conn.scalar(text("""
            INSERT INTO metadata.load_log(source_code,object_key,status)
            VALUES ('synthetic','no-run',:state) RETURNING load_id
        """), {"state": status})
    row = operation(db, key)
    assert row.status == status and row.quality_run_id is None
    assert row.quality_pair_status is None and row.checks_total == 0


def test_operation_repeat(db, case):
    source, policy, _, _, create = case
    ids = create()
    for iteration in (1, 2):
        run = validate(db, source, policy)
        assert count(db, ids) == iteration * 68
        for split, expected in (("train", 32), ("test", 36)):
            row = operation(db, ids[split])
            assert row.checks_total == expected and row.checks_failed == 0
            assert row.quality_run_id == run.quality_run_id
            assert row.quality_loads == ids and row.quality_pair_status == "pass"


@pytest.mark.parametrize("fail_first", [True, False])
def test_operation_status_change(db, case, fail_first):
    source, policy, _, _, create = case
    ids = create()
    for index, fail in enumerate((fail_first, not fail_first)):
        archive = dict(policy["archive"])
        if fail:
            archive["train"] = [DAY, DAY + timedelta(days=6)]
        current = policy | {"version": f"test-{index}", "archive": archive}
        run = validate(db, source, current)
        row = operation(db, ids["train"])
        assert row.quality_run_id == run.quality_run_id and row.rules_version == current["version"]
        assert row.checks_failed == int(fail)
        assert row.quality_pair_status == ("fail" if fail else "pass")
        assert gate(db, ids, current, source) == ("blocked" if fail else "allowed")
        assert gate(db, ids, policy, source) == "blocked"


def test_operations_separate_and_shared(db, case):
    source, policy, _, _, create = case
    a = create()
    b = create()
    first = validate(db, source, policy, a["train"], a["test"])
    second = validate(db, source, policy, b["train"], b["test"])
    assert operation(db, a["test"]).quality_run_id == first.quality_run_id
    assert operation(db, b["test"]).quality_run_id == second.quality_run_id
    mixed = validate(db, source, policy, a["train"], b["test"])
    for key in mixed.loads.values():
        assert operation(db, key).quality_loads == mixed.loads
    assert operation(db, a["test"]).quality_run_id == first.quality_run_id
    assert operation(db, b["train"]).quality_run_id == second.quality_run_id


def test_operations_pair_failure(db, case):
    source, policy, train, test, create = case
    for row in train:
        row["atm"] = test[0]["atm"]
    ids = create()
    validate(db, source, policy)
    a, b = [operation(db, ids[s]) for s in ("train", "test")]
    assert a.quality_pair_status == b.quality_pair_status == "fail"
    assert (a.checks_failed, b.checks_failed) == (1, 0)
    assert gate(db, ids, policy, source) == "blocked"


@pytest.mark.parametrize("fault", ["missing", "duplicate", "wrong_manifest", "wrong_pair"])
def test_operations_ignore_invalid_run(db, case, fault):
    import json

    source, policy, _, _, create = case
    ids = create()
    good = validate(db, source, policy)
    bad_id = str(uuid4())
    with db.begin() as conn:
        data = conn.scalars(text("""
            SELECT details FROM metadata.data_quality_log
            WHERE details->>'quality_run_id'=:id ORDER BY check_id
        """), {"id": good.quality_run_id}).all()
        if fault == "missing":
            data.pop()
        elif fault == "duplicate":
            data[-1] = data[0]
        elif fault == "wrong_manifest":
            for entry in data:
                entry["manifest"][0] = "test:unknown"
        else:
            data[0]["loads"]["test"] = -100
        conn.execute(text("""
            INSERT INTO metadata.data_quality_log
              (load_id, rule_code, category, failed_count, status, action_taken, details)
            VALUES (:load_id,:rule_code,:category,:failed_count,:status,:action,CAST(:payload AS jsonb))
        """), [d | {"payload": json.dumps(d | {"quality_run_id": bad_id})} for d in data])
    for key in ids.values():
        assert operation(db, key).quality_run_id == good.quality_run_id
    assert gate(db, ids, policy, source) == "blocked"


def test_operations_forecast(db, case):
    source, policy, train, _, create = case
    ids = create()
    with db.begin() as conn:
        atm = uuid4().hex
        conn.execute(text("INSERT INTO core.dim_atm VALUES (:atm,:id)"),
                     {"atm": atm, "id": ids["train"]})
        conn.execute(text("INSERT INTO core.dim_calendar (calendar_day) VALUES (:d) ON CONFLICT DO NOTHING"),
                     {"d": DAY})
        period = conn.scalar(text("""
            INSERT INTO core.forecast_periods (atm_id,start_day,purpose)
            VALUES (:atm,:day,'blind') RETURNING period_id
        """), {"atm": atm, "day": DAY})
        model = conn.scalar(text("""
            INSERT INTO core.model_versions (model_name,version,parameters,code_version)
            VALUES (:name,'demo','{}','demo') RETURNING model_id
        """), {"name": uuid4().hex})
        key = conn.scalar(text("""
            INSERT INTO core.forecast_runs (period_id,model_id,cutoff_at,input_hash,attempt_no,status)
            VALUES (:period,:model,now(),'demo',1,'failed') RETURNING run_id
        """), {"period": period, "model": model})
    row = operation(db, key, "forecast")
    assert row.status == "failed" and row.checks_total is None and row.quality_run_id is None
