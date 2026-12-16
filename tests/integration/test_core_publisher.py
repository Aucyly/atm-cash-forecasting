"""Только синтетические версии в отдельной БД pas_test_*."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.metadata import lineage
from src.processing.core_publisher import Blocked, publish
from src.quality.results import read_policy
from src.quality.validator import validate
from src.utils.config import load_settings
from test_data_quality import DAY, insert, sample

AMOUNT = Decimal("1.2345678901234567890123456789")


def batch(db, *, checked=True, invalid=False, atm=None, amount=AMOUNT, gap=True):
    source = replace(load_settings().csv, source_code=uuid4().hex)
    policy = read_policy()
    policy["archive"] = {s: [DAY, DAY+timedelta(days=60)] for s in ("train", "test")}
    atm = atm or "00"+uuid4().hex[2:]
    train = [sample(atm, i, 0 if i == 0 else amount) for i in range(61) if i != 5 or not gap]
    test = []
    for end in (58, 60):
        name = uuid4().hex
        test.extend(sample(name, i, i+1 if i <= end-14 else None) for i in range(end+1))
    if invalid:
        test[-1] = sample(name, 60, 9)
    with db.begin() as conn:
        ids = (insert(conn, source, "train", train), insert(conn, source, "test", test))
    if checked:
        validate(db, source, policy, *ids)
    return (db, source, policy, *ids), atm


def snapshot(db):
    with db.connect() as c:
        return [c.execute(text(f"SELECT count(*),sum(hashtextextended(t::text,0)) FROM {name} t")).one()
                for name in ("core.dim_atm", "core.dim_calendar", "core.fact_withdrawals",
                             "core.forecast_periods", "metadata.data_lineage")] + [
            c.execute(text("SELECT sequencename,last_value FROM pg_sequences ORDER BY 1")).all()]


def test_publish_and_trace(empty_core_db):
    publish_db = empty_core_db
    args, atm = batch(publish_db)
    before = snapshot(publish_db)
    preview = publish(*args, dry_run=True)
    assert not any(preview["added"].values()) and before == snapshot(publish_db)
    report = publish(*args[:3])
    assert report["decision"] == "allowed_with_warnings"
    assert report["added"] == preview["planned"]
    assert report["added"] == dict(dim_atm=3, dim_calendar=61, fact_withdrawals=152,
                                   forecast_periods=2, data_lineage=9)
    with publish_db.connect() as c:
        assert c.execute(text("SELECT count(*),max(calendar_day)-min(calendar_day)+1,"
                              "max(iso_weekday) FILTER(WHERE calendar_day='2020-02-29') "
                              "FROM core.dim_calendar")).one() == (61,61,6)
        assert c.execute(text("""
            SELECT a.first_load_id,f.target,s.row_no,l.artifact_id=r.artifact_id
            FROM core.fact_withdrawals f JOIN core.dim_atm a USING(atm_id)
            JOIN staging.withdrawals s USING(load_id,atm_id,value_day,target,split)
            JOIN metadata.load_log l USING(load_id) JOIN raw.artifacts r USING(artifact_id)
            WHERE f.atm_id=:atm AND f.value_day='2020-01-02'
        """), dict(atm=atm)).one() == (args[3],AMOUNT,2,True)
        assert c.execute(text("SELECT count(DISTINCT start_day),bool_and(purpose='blind') "
                              "FROM core.forecast_periods")).one() == (2,True)
        assert c.execute(text("""
            SELECT count(*),count(target),count(*) FILTER(WHERE is_blind AND NOT has_fact),
                   count(*) FILTER(WHERE is_gap AND NOT is_blind),count(*) FILTER(WHERE target=0)
            FROM mart.mart_features
        """)).one() == (181,152,28,1,1)
        assert c.execute(text("SELECT load_id,count(*),count(DISTINCT downstream) "
                              "FROM metadata.data_lineage GROUP BY 1 ORDER BY 1")).all() == [
                                  (args[3],4,4),(args[4],5,5)]
    after = snapshot(publish_db)
    assert not any(publish(*args)["added"].values())
    assert after == snapshot(publish_db)


@pytest.mark.parametrize("reason", ["absent","fail","version","signature","changed","skipped","failed","pair"])
def test_block(publish_db, reason):
    args, _ = batch(publish_db, checked=reason!="absent", invalid=reason=="fail")
    db, source, policy, train, test = args
    if reason == "version":
        policy["version"] = "2"
    if reason == "signature":
        policy["window"] += 1
    if reason == "pair":
        args = (*args[:3], test, train)
    with db.begin() as c:
        if reason == "changed":
            c.execute(text("INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) "
                           "VALUES(:id,999,false,'[]')"), dict(id=train))
        if reason in ("skipped", "failed"):
            c.execute(text("UPDATE metadata.load_log SET status=:status WHERE load_id=:id"),
                      dict(status=reason,id=train))
    before = snapshot(db)
    with pytest.raises(Blocked):
        publish(*args)
    assert before == snapshot(db)


def test_later_version(publish_db):
    args, atm = batch(publish_db, gap=False)
    assert publish(*args)["decision"] == "allowed"
    next_args, _ = batch(publish_db, atm=atm)
    assert publish(*next_args)["existing"]["fact_withdrawals"] == 60
    with publish_db.connect() as c:
        assert c.scalar(text("SELECT first_load_id FROM core.dim_atm WHERE atm_id=:a"), {"a":atm}) == args[3]
    changed, _ = batch(publish_db, atm=atm, amount=2)
    before = snapshot(publish_db)
    with pytest.raises(Blocked, match="Конфликт"):
        publish(*changed)
    assert before == snapshot(publish_db)


def test_concurrent(publish_db):
    args, _ = batch(publish_db)
    barrier = Barrier(2)

    def launch():
        barrier.wait(timeout=10)
        return publish(*args)["added"]

    with ThreadPoolExecutor(2) as pool:
        results = [pool.submit(launch) for _ in range(2)]
        counts = [f.result(timeout=30) for f in results]
    assert sorted(r["data_lineage"] for r in counts) == [0,9]
    assert sorted(r["fact_withdrawals"] for r in counts) == [0,152]


def test_partial(publish_db):
    args, atm = batch(publish_db)
    with publish_db.begin() as conn:
        conn.execute(text("INSERT INTO core.dim_atm VALUES (:atm,:load)"),
                     dict(atm=atm, load=args[3]))
        lineage.register(conn, lineage.missing_edges(conn, {"train": args[3]})[:1])
    report = publish(*args)
    assert report["added"]["dim_atm"] == 2
    assert report["added"]["fact_withdrawals"] == 152
    assert report["added"]["data_lineage"] == 8
    assert not any(publish(*args)["added"].values())


def test_atomic(publish_db, monkeypatch):
    args, _ = batch(publish_db)
    before = snapshot(publish_db)
    register = lineage.register

    def stop(conn, edges):
        register(conn, edges[:1])
        raise RuntimeError("stop")

    monkeypatch.setattr(lineage, "register", stop)
    with pytest.raises(RuntimeError, match="stop"):
        publish(*args)
    # Последовательности PostgreSQL при откате не возвращаются назад.
    assert snapshot(publish_db)[:-1] == before[:-1]
