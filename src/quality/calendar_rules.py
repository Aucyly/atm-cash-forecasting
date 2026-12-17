"""Проверки одного календарного года. Эталон дат строится независимо от загрузчика."""
import hashlib
import json
from datetime import date, timedelta

import yaml
from sqlalchemy import text

from src.ingestion.calendar_loader import parse
from src.quality.results import CATEGORIES, Result
from src.utils.config import ROOT

CODES = set("""days flags first last coverage gaps size leap unique_days unique_rows distinct_count array_duplicates valid issues json dates booleans source key schema fields year ordinal bounds numbers marked success artifact hash written read dimension holidays preholidays nowork archive years newer received availability""".split())
WARN = {"availability", "newer", "years", "fields"}


def read_policy():
    policy = yaml.safe_load((ROOT / "config/calendar_quality.yaml").read_text(encoding="utf-8"))
    rules = policy["rules"]
    if (not policy["version"] or len(rules) != len(CODES) or {r["code"] for r in rules} != CODES
            or {r["category"] for r in rules} != set(CATEGORIES)):
        raise ValueError("Неполная конфигурация контроля календаря")
    for rule in rules:
        rule["scope"] = "calendar"
        if rule["severity"] != ("warn" if rule["code"] in WARN else "fail"):
            raise ValueError("Изменена критичность календарного правила")
    return policy


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str, allow_nan=False,
                                     separators=(",", ":")).encode()).hexdigest()


def signature(policy, source):
    return digest([policy, source.source_code, source.schema_version, source.url, source.required_fields])


def inputs(conn, load, year):
    link = conn.execute(text("""
        SELECT l.*, a.source_code AS origin,a.object_key AS filename,a.schema_version,a.sha256,
               a.payload,a.received_at,
               (SELECT count(*) FROM raw.artifacts b WHERE b.source_code=l.source_code
                  AND b.object_key=l.object_key AND (b.received_at,b.artifact_id)>(a.received_at,a.artifact_id)
                  AND NOT EXISTS (SELECT FROM metadata.load_log x
                                  WHERE x.artifact_id=b.artifact_id AND x.status='success')) AS newer
        FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id) WHERE l.load_id=:id
    """), {"id":load}).mappings().one()
    rows = conn.execute(text("""
        SELECT row_no,calendar_day,in_holidays,in_preholidays,in_nowork,valid,issues
        FROM staging.calendar_days WHERE load_id=:id ORDER BY row_no
    """), {"id":load}).all()
    dim = set(conn.scalars(text("""
        SELECT calendar_day FROM core.dim_calendar WHERE calendar_day BETWEEN :lo AND :hi
    """), {"lo":date(year,1,1),"hi":date(year,12,31)}))
    return link, rows, dim


def snapshot(link, rows, dim):
    # Привязка допуска к байтам, идентичности версии, счётчикам и всем строкам.
    return digest([link["load_id"], link["status"], link["source_code"], link["object_key"],
                   link["artifact_id"], link["origin"], link["filename"], link["schema_version"],
                   link["sha256"], hashlib.sha256(link["payload"] or b"").hexdigest(),
                   link["rows_read"], link["rows_written"], link["received_at"],
                   [tuple(r) for r in rows], sorted(dim)])


def measure(conn, source, policy, load, year, archive, available):
    link, rows, dim = inputs(conn, load, year)
    lo, hi = date(year,1,1), date(year,12,31)
    expected = {lo+timedelta(days=i) for i in range((hi-lo).days+1)}
    n = len(rows)
    days = [r.calendar_day for r in rows if r.calendar_day is not None]
    unique = set(days)
    values = {}

    def check(code, failed, checked=1, **metrics):
        values[code] = (int(failed), checked, metrics)

    check("days", n-len(days), n)
    check("flags", sum(None in r[2:5] for r in rows), n)
    check("first", lo not in unique)
    check("last", hi not in unique)
    check("coverage", len(expected-unique), len(expected))
    inside = unique & expected
    gaps = (max(inside)-min(inside)).days+1-len(inside) if inside else len(expected)
    check("gaps", gaps, len(expected))
    check("size", n != len(expected), actual=n, expected=len(expected))
    feb = date(year,3,1)-timedelta(days=1)
    check("leap", feb.day == 29 and feb not in unique, int(feb.day == 29))
    check("unique_days", len(days)-len(unique), len(days))
    check("unique_rows", n-len({r.row_no for r in rows}), n)
    check("distinct_count", n != len(unique))
    check("valid", sum(not r.valid for r in rows), n)
    check("issues", sum(r.issues != [] for r in rows), n)
    check("booleans", sum(type(v) is not bool for r in rows for v in r[2:5]), n*3)

    payload = link["payload"] or b""
    fields = source.required_fields
    doc, stats = {}, {}
    try:
        raw = json.loads(payload.decode("utf-8-sig"))
        structure = (isinstance(raw, dict) and "nowork2020" not in raw
                     and all(isinstance(raw.get(k), list) for k in fields))
    except (ValueError, RecursionError):
        structure = False
    try:
        # Используем загрузчик для проверки контракта, но не его сформированные строки.
        _, stats = parse(payload, year, fields)
        doc = raw
    except (ValueError, RecursionError):
        pass
    check("json", not structure)
    check("dates", not stats)
    check("array_duplicates", stats.get("duplicates", 1), stats.get("rows_read", 1))
    check("fields", stats.get("extra_fields", 0), len(doc))
    check("source", link["source_code"] != source.source_code or link["origin"] != source.source_code)
    key = source.url.format(year=f"{year:04}").rsplit("/",1)[1]
    check("key", link["object_key"] != key or link["filename"] != key, year=year)
    check("schema", link["schema_version"] != source.schema_version)
    check("year", sum(d.year != year for d in days), len(days))
    check("ordinal", sum(r.calendar_day is None or r.row_no != (r.calendar_day-lo).days+1
                         for r in rows), n)
    check("bounds", not days or min(days) != lo or max(days) != hi)
    check("numbers", sum(not 1 <= r.row_no <= len(expected) for r in rows), n)
    marked = {r.calendar_day for r in rows if any(r[2:5])}
    check("marked", len(marked)>len(expected), marked=len(marked),
          ordinary=sum(r[2:5] == (False,False,False) for r in rows),
          overlaps=sum(sum(bool(v) for v in r[2:5])>1 for r in rows),
          **{key:sum(r[i] is True for r in rows) for i,key in enumerate(fields,2)})
    check("success", link["status"] != "success")
    check("artifact", not link["artifact_id"] or not payload, artifact_id=link["artifact_id"],
          snapshot=snapshot(link, rows, dim))
    check("hash", not payload or hashlib.sha256(payload).hexdigest() != link["sha256"])
    check("written", link["rows_written"] != n, actual=n)
    check("read", not doc or link["rows_read"] != sum(len(doc[k]) for k in fields),
          elements=stats.get("rows_read"))
    check("dimension", len((expected | unique)-dim), len(expected | unique))
    for i, key in enumerate(fields, 2):
        members = set(doc.get(key, []))
        errors = sum(r.calendar_day is None or r[i] is not (r.calendar_day.isoformat() in members)
                     for r in rows)
        check(key, errors+len(expected-unique) if doc else max(n,1), n+len(expected-unique))
    check("archive", year not in archive)
    check("years", len(archive-available), len(archive), missing=sorted(archive-available))
    check("newer", link["newer"], max(1,link["newer"]))
    check("received", link["received_at"] is None, received_at=link["received_at"])
    check("availability", 1, published_at=None)
    for rule in policy["rules"]:
        code, severity = rule["code"], rule["severity"]
        failed, checked, metrics = values[code]
        status = severity if failed else "pass"
        action = {"pass":"Проверено", "warn":"Учесть ограничение", "fail":"Блокировать публикацию"}
        yield Result(code, rule["category"], load, "calendar", status, checked, failed,
                     "проверяемых объектов", rule["title"], rule["title"], severity,
                     action[status], metrics)
