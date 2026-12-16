from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.ingestion import csv_loader
from src.ingestion.csv_loader import load_csv
from src.utils.config import load_settings

HEADER = b"atm_id,value_day,target\n"
GOOD = HEADER + b"001,2021-01-01,0\n001,2021-01-02,123.456789012345678901\n"


@pytest.fixture
def source(tmp_path):
    files = {s: tmp_path / (s + ".csv") for s in ("train", "test")}
    return replace(load_settings().csv, files=files, source_code=uuid4().hex, batch_size=1)


def query(db, sql, load_id):
    with db.connect() as conn:
        return conn.execute(text(sql), {"id": load_id}).mappings().all()


def attempt(db, r):
    return query(db, "SELECT * FROM metadata.load_log WHERE load_id=:id", r.load_id)[0]


def rows(db, r):
    return query(db, "SELECT * FROM staging.withdrawals WHERE load_id=:id ORDER BY row_no",
                 r.load_id)


def test_train(db, source):
    source.files["train"].write_bytes(GOOD)
    r = load_csv(db, source, "train")
    assert r.status == "success", r.error
    a, b = rows(db, r)
    assert a["atm_id"] == "001" and a["target"] == 0 and not a["target_missing"]
    assert a["value_day"] == date(2021, 1, 1) and a["split"] == "train"
    assert b["target"] == Decimal("123.456789012345678901") and b["row_no"] == 2
    log = attempt(db, r)
    assert log["rows_read"] == log["rows_written"] == 2 and log["status"] == "success"
    obj = query(db, "SELECT * FROM raw.artifacts WHERE artifact_id=:id", r.artifact_id)[0]
    assert obj["payload"] == GOOD and obj["sha256"] == sha256(GOOD).hexdigest() == r.digest
    assert log["artifact_id"] == r.artifact_id and r.size == len(GOOD)


def test_missing_target_and_duplicates(db, source):
    source.files["test"].write_bytes(HEADER + b"007,2021-02-01,\n"*2)
    r = load_csv(db, source, "test")
    assert r.status == "success" and r.rows_written == 2 and r.invalid == 0
    for row in rows(db, r):
        assert row["split"] == "test" and row["valid"] and row["issues"] == []
        assert row["target"] is None and row["target_missing"]


def test_bad_types_preserved(db, source):
    source.files["test"].write_bytes(HEADER + b"007,2021-02-30,20\n007,2021-02-01,bad\n")
    r = load_csv(db, source, "test")
    assert r.status == "success" and r.invalid == 2
    a, b = rows(db, r)
    assert not a["valid"] and a["value_day"] is None and "invalid_value_day" in a["issues"]
    assert not b["valid"] and b["target"] is None and not b["target_missing"]
    assert "invalid_target" in b["issues"]


def test_extra_column(db, source, monkeypatch):
    notices = []
    monkeypatch.setattr(csv_loader.log, "warning", lambda *args, **kw: notices.append(args))
    source.files["test"].write_bytes(b"target,x,value_day,atm_id\n12,z,2021-01-01,003\n")
    r = load_csv(db, source, "test")
    assert r.status == "success" and notices and rows(db, r)[0]["atm_id"] == "003"


@pytest.mark.parametrize("data,reason", [
    (b"", "EmptyCsv"), (HEADER, "EmptyCsv"),
    (b"atm_id,value_day\n", "MissingColumn"),
    (b"atm_id,target,value_day,target\n", "InvalidHeader"),
    (GOOD+b"3,4\n", "InvalidWidth"), (GOOD+b"\n", "InvalidWidth"),
    (HEADER+b"3,2021-01-01,\xff", "UnicodeDecodeError"),
    (GOOD+b'3,2021-01-01,"broken', "CSVError"),
])
def test_bad_format_preserves_original_and_rolls_back(db, source, data, reason):
    source.files["train"].write_bytes(data)
    r = load_csv(db, source, "train")
    assert r.status == "failed" and r.error == reason
    record = attempt(db, r)
    assert record["status"] == "failed" and record["error_message"]
    assert record["rows_written"] == 0 and not rows(db, r)
    assert record["artifact_id"] == r.artifact_id
    assert query(db, "SELECT payload FROM raw.artifacts WHERE artifact_id=:id",
                 r.artifact_id)[0]["payload"] == data
    if reason == "InvalidWidth":
        assert record["rows_read"] == 3  # Два предыдущих пакета уже прошли COPY.


def test_absent(db, source):
    r = load_csv(db, source, "train")
    assert r.error == "FileNotFoundError" and attempt(db, r)["status"] == "failed"
    assert attempt(db, r)["artifact_id"] is None


def test_versions(db, source):
    source.files["train"].write_bytes(GOOD)
    first, repeat = [load_csv(db, source, "train") for _ in range(2)]
    assert first.status == "success" and repeat.status == "skipped"
    assert first.load_id != repeat.load_id and first.artifact_id == repeat.artifact_id
    assert attempt(db, repeat)["rows_read"] == attempt(db, repeat)["rows_written"] == 0
    assert not rows(db, repeat)
    source.files["train"].write_bytes(GOOD + b"001,2021-01-03,4\n")
    changed = load_csv(db, source, "train")
    assert changed.status == "success" and changed.artifact_id != first.artifact_id
    assert len(rows(db, changed)) == 3 and len(rows(db, first)) == 2


def test_retry_existing_bytes(db, source):
    source.files["train"].write_bytes(GOOD)
    bad = load_csv(db, replace(source, delimiter=";"), "train")
    retry = load_csv(db, source, "train")
    assert bad.status == "failed" and retry.status == "success"
    assert retry.artifact_id == bad.artifact_id and retry.rows_written == 2


def test_same_snapshot(db, source, monkeypatch):
    path = source.files["train"]
    path.write_bytes(GOOD)
    original = csv_loader.store_original

    def change_file(*args):
        path.write_bytes(b"another version")
        return original(*args)

    monkeypatch.setattr(csv_loader, "store_original", change_file)
    result = load_csv(db, source, "train")
    assert result.rows_written == 2 and result.digest == sha256(GOOD).hexdigest()


def test_concurrent_loads(db, source, monkeypatch):
    source.files["train"].write_bytes(GOOD)
    ready = Barrier(2, timeout=10)
    check = csv_loader.already_loaded

    def together(*args):
        ready.wait()
        return check(*args)

    monkeypatch.setattr(csv_loader, "already_loaded", together)
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(lambda _: load_csv(db, source, "train"), range(2))
    assert {a.status, b.status} == {"skipped", "success"}
    assert a.artifact_id == b.artifact_id and a.load_id != b.load_id
    assert len(rows(db, a)) + len(rows(db, b)) == 2
