"""Синтетический архив и имитация HTTP в изолированных БД."""
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

import pytest
from sqlalchemy import text

from src.ingestion import calendar_loader, fx_loader
from src.ingestion.http_client import ResponseData, FetchError
from src.metadata.load_log import start_load
from src.orchestration import pipeline
from src.orchestration.session import KEY, pipeline_session, Blocked
from src.quality.results import read_policy
from src.utils.config import load_settings

TABLES = ("raw.artifacts", "metadata.load_log", "metadata.data_quality_log", "metadata.data_lineage",
          "staging.withdrawals", "staging.calendar_days", "staging.fx_rates", "core.dim_atm",
          "core.dim_calendar", "core.fact_withdrawals", "core.forecast_periods", "core.calendar_flags",
          "core.fx_rates")


def state(db):
    with db.connect() as c:
        return {name: c.execute(text(f"SELECT count(*),sum(hashtextextended(t::text,0)) FROM {name} t"))
                .one() for name in TABLES}


@pytest.fixture
def case(empty_core_db, tmp_path, monkeypatch):
    cfg = load_settings()
    files = {s: tmp_path/key for s, key in cfg.csv.keys.items()}
    cfg = replace(cfg, csv=replace(cfg.csv, files=files))
    policy = read_policy()
    for split, path in files.items():
        lo, hi = policy["archive"][split]
        atm = ("a" if split=="train" else "b") * 32
        days = [lo] + [hi-timedelta(days=i) for i in reversed(range(45))]
        rows = [f"{atm},{d}," + ("" if split=="test" and (hi-d).days<policy["horizon"]
                                 else "12.1234567890123456789") for d in days]
        path.write_text("atm_id,value_day,target\n"+"\n".join(rows), encoding="utf-8")
    mock = dict(calls=[], fault=None)

    def fake(session, url, source):
        mock["calls"].append(url)
        if source == cfg.calendar:
            data = b'{"holidays":[],"nowork":[],"preholidays":[]}'
            if mock["fault"] == "json":
                data = b"{"
            if mock["fault"] == "http":
                raise FetchError("HTTP 503", 503)
            if mock["fault"] == "new" and "2020" in url:
                data = data.replace(b'"nowork":[]', b'"nowork":["2020-01-02"]')
        else:
            query = parse_qs(urlsplit(url).query)
            val = query["VAL_NM_RQ"][0]
            lo, hi = [query[k][0].replace("/",".") for k in ("date_req1","date_req2")]
            data = (f'<ValCurs ID="{val}" DateRange1="{lo}" DateRange2="{hi}">'
                    f'<Record Date="{lo}" Id="{val}"><Nominal>1</Nominal>'
                    '<Value>70,5</Value></Record></ValCurs>').encode()
            if mock["fault"] == "xml":
                data = b"<"
        return ResponseData(data, datetime.now(timezone.utc), 200, "", "")

    monkeypatch.setattr(calendar_loader, "fetch", fake)
    monkeypatch.setattr(fx_loader, "fetch", fake)

    def run(**kwargs):
        return pipeline.run_pipeline(engine=empty_core_db, settings=cfg,
                                     directory=tmp_path/"reports", **kwargs)
    return run, mock, files


def test_demo(case, empty_core_db, tmp_path):
    run, mock, files = case
    db = empty_core_db
    initial = state(db)
    plan = run()
    assert plan["status"] == "planned" and not mock["calls"] and initial == state(db)
    first = run(apply=True, refresh=True)
    print(pipeline.summary(first))
    assert first["status"] == "success_with_warnings"
    assert first["totals"]["controls_created"] == 7
    metrics = first["stages"]["integration"]["metrics"]
    assert metrics["facts"] == 78 and metrics["blind"] == 14
    assert metrics["positions"] == metrics["facts"] + metrics["gaps"] + metrics["blind"]
    assert metrics["duplicates"] == metrics["lost_or_changed"] == metrics["uncovered"] == 0
    before = state(db)
    assert first["totals"]["lineage_added"] == before["metadata.data_lineage"][0] == 39
    mock["calls"].clear()
    second = run(apply=True)
    print(pipeline.summary(second))
    assert not mock["calls"] and state(db) == before
    assert second["totals"]["core_added"] == second["totals"]["lineage_added"] == 0
    assert second["totals"]["controls_reused"] == 7 and second["totals"]["objects_reused"] == 8
    assert second["totals"]["warnings"] == first["totals"]["warnings"]
    assert not any(second["stages"]["bank"]["publication"][0]["added"].values())
    assert second["stages"]["integration"]["metrics"] == metrics
    assert run()["status"] == "success_with_warnings" and not mock["calls"]
    assert run(refresh=True)["status"] == "success_with_warnings" and len(mock["calls"]) == 6
    assert state(db) == before
    repeated = run(apply=True, refresh=True)
    assert repeated["status"] == "success_with_warnings"
    for group in ("calendar", "fx"):
        for new, old in zip(repeated["versions"][group], first["versions"][group], strict=True):
            assert new["load_id"] == old["load_id"] != new["attempt_id"]
            assert new["attempt_status"] == "skipped"
    after = state(db)
    assert [k for k in before if before[k]!=after[k]] == ["metadata.load_log"]
    mock["fault"] = "new"
    assert run(refresh=True)["status"] == "planned" and after == state(db)
    updated = run(apply=True, refresh=True)
    assert updated["status"] == "success_with_warnings"
    assert updated["totals"]["controls_created"] == 1
    assert updated["versions"]["calendar"][0]["load_id"] != first["versions"]["calendar"][0]["load_id"]
    assert updated["stages"]["integration"]["metrics"] == metrics
    path = files["train"]
    path.write_text(path.read_text().replace(",12.", ",-12.", 1))
    failed = run(apply=True)
    print(pipeline.summary(failed))
    assert failed["status"] == "blocked" and failed["stages"]["calendar"]["status"] == "skipped"
    assert failed["stages"]["bank"]["quality"][0]["errors"]
    assert state(db)["core.fact_withdrawals"] == before["core.fact_withdrawals"]
    for report in (first, second, failed):
        folder = tmp_path/"reports"/report["pipeline_run_id"]
        raw = (folder/"report.json").read_text("utf8")
        assert json.loads(raw) == report
        for data in (raw, (folder/"summary.txt").read_text("utf8")):
            assert all(secret not in data for secret in (str(tmp_path), "a"*32, "b"*32,
                                                        "12.1234567890123456789", load_settings().password))



@pytest.mark.parametrize("fault,stage", [("http","calendar"), ("json","calendar"), ("xml","fx")])
def test_resume(case, empty_core_db, fault, stage):
    run, mock, _ = case
    mock["fault"] = fault
    failed = run(apply=True, refresh=True)
    assert failed["status"] == "blocked" and failed["stages"][stage]["status"] == "blocked"
    assert failed["stages"]["integration"]["status"] == "skipped"
    assert state(empty_core_db)["core.fact_withdrawals"][0] == 78
    offline = run()
    assert offline["status"] == "blocked" and "offline" in offline["errors"][0]
    mock["fault"] = None
    good = run(apply=True, refresh=True)
    assert good["status"] == "success_with_warnings"
    assert good["stages"]["bank"]["status"] == "reused"
    assert state(empty_core_db)["metadata.data_quality_log"][0] == 332


def test_missing_and_running(case, empty_core_db):
    run, mock, files = case
    db = empty_core_db
    start_load(db, "synthetic", "unfinished")
    before = state(db)
    assert run(apply=True)["stages"]["recovery"]["status"] == "blocked"
    files["test"].rename(files["test"].with_suffix(".absent"))
    assert run(apply=True)["stages"]["init"]["status"] == "blocked"
    assert state(db) == before and not mock["calls"]


def test_changed_snapshot(case, empty_core_db):
    run, _, files = case
    db = empty_core_db
    first = run(apply=True, refresh=True)
    assert first["status"] == "success_with_warnings"
    load = first["versions"]["bank"][0]["load_id"]
    with db.begin() as conn:
        conn.execute(text("INSERT INTO staging.withdrawals(load_id,row_no,valid,issues) "
                          "VALUES(:id,999,false,'[]')"), dict(id=load))
    before = state(db)
    for apply in (False, True):
        blocked = run(apply=apply)
        assert blocked["status"] == "blocked" and "отпечаток" in blocked["errors"][0]
        assert state(db) == before


def test_conflicting_fact(case, empty_core_db):
    run, _, files = case
    assert run(apply=True, refresh=True)["status"] == "success_with_warnings"
    before = state(empty_core_db)
    path = files["train"]
    path.write_text(path.read_text().replace(",12.", ",13.", 1))
    failed = run(apply=True)
    assert failed["status"] == "blocked" and "Конфликт" in failed["errors"][0]
    after = state(empty_core_db)
    for table in ("core.fact_withdrawals","metadata.data_lineage","core.forecast_periods"):
        assert before[table] == after[table]


def test_lock(case, empty_core_db):
    run, mock, _ = case
    db = empty_core_db
    with pipeline_session(db, True):
        assert run(apply=True)["status"] == "blocked"
    assert not mock["calls"]
    with pipeline_session(db, True) as session:
        with session.begin() as conn:
            assert conn.scalar(text("SELECT 1")) == 1
        session.conn.invalidate()
        with pytest.raises(Blocked), session.begin() as conn:
            conn.execute(text("INSERT INTO metadata.load_log(source_code,object_key) VALUES ('x','y')"))
    with pipeline_session(db, True) as session:
        with pytest.raises(Blocked), session.begin() as conn:
            conn.execute(text("SELECT pg_advisory_unlock(:a,:b)"), dict(a=KEY[0], b=KEY[1]))
            conn.execute(text("INSERT INTO metadata.load_log(source_code,object_key) VALUES ('x','y')"))
    assert not state(db)["metadata.load_log"][0]
    assert db.pool.checkedout() == 0


def test_old_warnings_not_counted(case, empty_core_db):
    from src.quality.validator import validate
    run, _, files = case
    first = run(apply=True, refresh=True)
    cfg = replace(load_settings().csv, files=files)
    ids = [o["load_id"] for o in first["versions"]["bank"]]
    other = validate(empty_core_db, cfg, read_policy(), *ids)
    before = state(empty_core_db)
    again = run(apply=True)
    assert again["stages"]["bank"]["quality"][0]["quality_run_id"] == other.quality_run_id
    assert again["totals"]["warnings"] == first["totals"]["warnings"]
    assert before == state(empty_core_db)


def test_partial_and_dry_quality(case, empty_core_db):
    from src.ingestion.csv_loader import load_csv
    run, _, files = case
    db = empty_core_db
    cfg = replace(load_settings().csv, files=files)
    for split in files:
        assert load_csv(db, cfg, split).status == "success"
    before = state(db)
    plan = run()
    assert plan["status"] == "planned"
    assert plan["stages"]["bank"]["quality"][0]["quality_run_id"] is None
    assert before == state(db)
    assert run(apply=True, refresh=True)["status"] == "success_with_warnings"


def test_read_only_and_interruption(case, empty_core_db, monkeypatch):
    run, mock, _ = case
    with pipeline_session(empty_core_db, False) as session:
        for _ in range(2):
            with session.begin() as conn:
                assert conn.scalar(text("SHOW transaction_read_only")) == "on"
    before = state(empty_core_db)

    def interrupt(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(pipeline, "resolve", interrupt)
    result = run(apply=True, refresh=True)
    assert result["status"] == "failed" and "KeyboardInterrupt" in result["errors"][0]
    assert not mock["calls"] and before == state(empty_core_db)
    with pipeline_session(empty_core_db, True):
        pass
