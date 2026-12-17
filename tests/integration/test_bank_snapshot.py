"""Подмены только на синтетических загрузках отдельной базы pas_test_*."""
import re
from decimal import Decimal

import pytest
from sqlalchemy import text

from conftest import admin
from src.metadata import quality_log
from src.processing import core_publisher as publisher
from src.quality import validator
from src.quality.bank_snapshot import snapshot
from src.quality.results import json_bytes
from test_core_publisher import AMOUNT, batch, snapshot as core_state
from test_data_quality import operation


def change(db, sql):
    # У приложения нет UPDATE/DELETE на staging. Второе соединение имитирует владельца.
    name = db.url.database
    if not re.fullmatch(r"pas_test_[0-9a-f]{32}", name):
        raise RuntimeError("Требуется временная тестовая база")
    admin("psql", "-X", "-v", "ON_ERROR_STOP=1", "-d", name, "-c",
          "SET lock_timeout='3s'; " + sql)


def history(db, train, test):
    with db.connect() as c:
        return c.execute(text("""
            SELECT count(*),sum(hashtextextended(q::text,0))
            FROM metadata.data_quality_log q WHERE load_id IN (:train,:test)
        """), dict(train=train, test=test)).one()


def blocked(args, reason):
    db, source, policy, train, test = args
    before = core_state(db), history(db, train, test)
    with db.connect() as c:
        loads = dict(train=train, test=test)
        assert quality_log.publication_decision(c, loads, policy, source) == "blocked"
    for dry in (True, False):
        with pytest.raises(publisher.Blocked, match=reason + ".*Повторите контроль"):
            publisher.publish(*args, dry_run=dry)
    assert before == (core_state(db), history(db, train, test))


def test_encoding():
    assert len({json_bytes([v]) for v in (None, "", 0, False, "0", "00")}) == 6
    assert json_bytes(["a\nb", "c"]) != json_bytes(["a", "b\nc"])
    assert json_bytes({"x": 1, "y": True}) == json_bytes({"y": True, "x": 1})


def test_order_and_batches(publish_db):
    args, _ = batch(publish_db)
    load = args[3]
    with publish_db.connect() as c:
        original = snapshot(c, load, batch_size=1)
        assert original == snapshot(c, load, batch_size=17)
        assert original["rows"] == 60 and original["algorithm"] == "SHA-256"
    change(publish_db, f"""
        CREATE TEMP TABLE tmp AS SELECT * FROM staging.withdrawals WHERE load_id={load};
        DELETE FROM staging.withdrawals WHERE load_id={load};
        INSERT INTO staging.withdrawals SELECT * FROM tmp ORDER BY row_no DESC;
    """)
    with publish_db.connect() as c:
        assert snapshot(c, load) == original
    assert publisher.publish(*args, dry_run=True)["planned"]["fact_withdrawals"] == 152


@pytest.mark.parametrize("assignment", [
    "target=9", "target=1.2345678901234567890123456788",
    "atm_id=substring(atm_id from 3)", "value_day=value_day+1", "split='test'",
    "target_missing=true", "valid=false", """issues='["changed"]'""",
    "row_no=999",
], ids=["target", "decimal", "leading_zeros", "day", "split", "missing", "valid", "issues", "row_no"])
def test_train_fields(publish_db, assignment):
    args, _ = batch(publish_db)
    change(publish_db, f"UPDATE staging.withdrawals SET {assignment} WHERE load_id={args[3]} AND row_no=2")
    blocked(args, "train.*не совпадает")


@pytest.mark.parametrize("sql", [
    "UPDATE staging.withdrawals SET target=0 WHERE load_id={id} AND row_no=59",
    "DELETE FROM staging.withdrawals WHERE load_id={id} AND row_no=2",
    "INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) VALUES ({id},999,false,'[]')",
    "UPDATE metadata.load_log SET rows_read=rows_read+1 WHERE load_id={id}",
    "UPDATE raw.artifacts SET schema_version='other' WHERE artifact_id="
    "(SELECT artifact_id FROM metadata.load_log WHERE load_id={id})",
    "UPDATE raw.artifacts SET payload='new',sha256=encode(sha256('new'::bytea),'hex') "
    "WHERE artifact_id=(SELECT artifact_id FROM metadata.load_log WHERE load_id={id})",
], ids=["null_to_zero", "delete", "insert", "counter", "schema", "bytes_and_sha"])
def test_test_changes(publish_db, sql):
    args, _ = batch(publish_db)
    change(publish_db, sql.format(id=args[4]))
    blocked(args, "test.*не совпадает")


def test_swap_recheck_and_repeat(publish_db):
    args, _ = batch(publish_db)
    db, source, policy, train, test = args
    stats = text("SELECT count(*),sum(target),min(target),max(target) FROM staging.withdrawals "
                 "WHERE load_id=:id")
    with db.connect() as c:
        before = c.execute(stats, dict(id=test)).one()
    change(db, f"UPDATE staging.withdrawals SET target=3-target WHERE load_id={test} AND row_no IN (1,2)")
    with db.connect() as c:
        assert c.execute(stats, dict(id=test)).one() == before
    blocked(args, "test.*не совпадает")
    preview = validator.validate(*args, dry_run=True)
    assert preview.dry_run and history(db, train, test)[0] == 68
    blocked(args, "test.*не совпадает")
    run = validator.validate(*args)
    assert history(db, train, test)[0] == 136
    assert operation(db, train).quality_run_id == run.quality_run_id
    before = core_state(db)
    planned = publisher.publish(*args, dry_run=True)["planned"]
    assert before == core_state(db)
    assert publisher.publish(*args)["added"] == planned
    assert planned["fact_withdrawals"] == 152 and planned["data_lineage"] == 9
    assert not any(publisher.publish(*args)["added"].values())


@pytest.mark.parametrize("expr,reason", [
    ("details #- '{metrics,snapshot}'", "нет отпечатка"),
    ("""jsonb_set(details,'{metrics,snapshot,version}','"other"')""", "неверный формат"),
    ("""jsonb_set(details,'{metrics,snapshot,algorithm}','"unknown"')""", "неверный формат"),
    ("""jsonb_set(details,'{metrics,snapshot,digest}','"broken"')""", "не совпадает"),
    ("jsonb_set(details,'{metrics,snapshot,load_id}','false')", "неверный формат"),
], ids=["legacy", "version", "algorithm", "digest", "binding"])
def test_invalid_proof(publish_db, expr, reason):
    args, _ = batch(publish_db)
    train = args[3]
    change(publish_db, f"UPDATE metadata.data_quality_log SET details={expr} "
                       f"WHERE load_id={train} AND rule_code='artifact_ok'")
    assert operation(publish_db, train).checks_total == 32
    blocked(args, reason)


def test_concurrent_quality(publish_db, monkeypatch):
    args, _ = batch(publish_db, checked=False)
    train = args[3]
    original = validator.snapshot

    def change_after_profile(conn, load):
        if load == train:
            change(publish_db, f"UPDATE staging.withdrawals SET target=7 WHERE load_id={train} AND row_no=2")
        return original(conn, load)

    monkeypatch.setattr(validator, "snapshot", change_after_profile)
    validator.validate(*args)
    blocked(args, "train.*не совпадает")


def test_concurrent_publish(publish_db, monkeypatch):
    args, _ = batch(publish_db)
    train = args[3]
    original = publisher.inspect_source

    def change_after_gate(conn, *params):
        change(publish_db, f"UPDATE staging.withdrawals SET target=7 WHERE load_id={train} AND row_no=2")
        return original(conn, *params)

    with monkeypatch.context() as m:
        m.setattr(publisher, "inspect_source", change_after_gate)
        assert publisher.publish(*args)["added"]["fact_withdrawals"] == 152
    with publish_db.connect() as c:
        assert c.execute(text("""
            SELECT s.target,f.target FROM staging.withdrawals s
            JOIN core.fact_withdrawals f USING(load_id,atm_id,value_day)
            WHERE load_id=:id AND row_no=2
        """), dict(id=train)).one() == (Decimal(7), AMOUNT)
    blocked(args, "train.*не совпадает")
