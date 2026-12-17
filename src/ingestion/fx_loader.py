"""Курсы XML_dynamic. Один объект — одна валюта и один интервал."""
import hashlib
import json
import logging
import re
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, localcontext
from time import perf_counter
from urllib.parse import urlencode

from defusedxml.ElementTree import fromstring
from sqlalchemy import text

from src.ingestion.artifacts import already_loaded, store_original
from src.ingestion.http_client import FetchError, fetch
from src.metadata.load_log import loading

log = logging.getLogger(__name__)


class FxError(ValueError):
    pass


def years(engine):
    with engine.connect() as conn:
        result = conn.scalars(text("""
            SELECT DISTINCT extract(year FROM calendar_day)::int FROM core.dim_calendar ORDER BY 1
        """)).all()
    if not result:
        raise FxError("Укажите год при пустом справочнике дат")
    return result


def request_info(source, code, year):
    if code not in source.currencies or not 1 <= year <= 9999:
        raise FxError("Неверная валюта или год")
    start = date.fromisoformat(f"{year:04}-{source.start_mm_dd}")
    end = date.fromisoformat(f"{year:04}-{source.end_mm_dd}")
    period = str(year) if (source.start_mm_dd,source.end_mm_dd)==("01-01","12-31") else f"{start}_{end}"
    params = dict(date_req1=start.strftime("%d/%m/%Y"), date_req2=end.strftime("%d/%m/%Y"),
                  VAL_NM_RQ=source.currencies[code])
    return dict(currency=code, year=year, object_key=f"cbr_{code}_{period}.xml",
                start=start, end=end, url=source.url+"?"+urlencode(params, safe="/"), **params)


def number(raw, name, issues):
    value = (raw or "").strip().replace(",", ".")
    if not value:
        issues.append("missing_"+name)
        return None
    if value.lower().lstrip("+-") in {"nan","snan","inf","infinity","∞"}:
        issues.append("nonfinite_"+name)
        return None
    if not re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?", value):
        issues.append("invalid_"+name)
        return None
    result = Decimal(value)
    if result.adjusted() >= 131072 or result.as_tuple().exponent < -16383:
        issues.append("overflow_"+name)
        return None
    if result <= 0:
        issues.append(("zero_" if result == 0 else "negative_")+name)
    return result


def nominal(raw, issues):
    value = (raw or "").strip()
    if not value:
        issues.append("missing_nominal")
        return None
    if not re.fullmatch(r"[+-]?[0-9]+", value):
        issues.append("invalid_nominal")
        return None
    value = Decimal(value)
    if not -(2**31) <= value < 2**31:
        issues.append("overflow_nominal")
        return None
    if value <= 0:
        issues.append("zero_nominal" if not value else "negative_nominal")
    return int(value)


def effective_day(raw, info, issues):
    value = (raw or "").strip()
    if not value:
        issues.append("missing_date")
        return None
    if not re.fullmatch(r"[0-9]{2}\.[0-9]{2}\.[0-9]{4}", value):
        issues.append("invalid_date_format")
        return None
    try:
        day = datetime.strptime(value, "%d.%m.%Y").date()
    except ValueError:
        issues.append("invalid_date")
        return None
    if not info["start"] <= day <= info["end"]:
        issues.append("outside_period")
    return day


def unit_matches(unit, nominal, value):
    """Допуск в половину последнего разряда VunitRate без промежуточного округления."""
    if not nominal or nominal < 0 or value is None or unit is None or unit <= 0:
        return False
    nominal = Decimal(nominal)
    with localcontext() as ctx:
        ctx.prec = sum(len(x.as_tuple().digits) for x in (value, nominal, unit)) + 8
        delta = abs(unit * nominal - value)
        return delta * 2 <= nominal * Decimal(1).scaleb(unit.as_tuple().exponent)


def parse(payload, info):
    root = fromstring(payload, forbid_dtd=True, forbid_entities=True, forbid_external=True)
    if root.tag != "ValCurs":
        raise FxError("Ожидался ValCurs")
    records = root.findall("Record")
    if not records:
        raise FxError("Нет валютных записей")
    expected = info["VAL_NM_RQ"]
    root_ids = {root.get(k) for k in ("Id","ID") if root.get(k)}
    if root_ids and root_ids != {expected}:
        raise FxError("Валюта ValCurs не соответствует запросу")
    for attr, boundary in (("DateRange1","start"),("DateRange2","end")):
        if attr in root.attrib and root.get(attr) != info[boundary].strftime("%d.%m.%Y"):
            raise FxError("Границы ответа не соответствуют запросу")
    fields = {"Nominal","Value","VunitRate"}
    extras = {e.tag for e in root if e.tag != "Record"}
    extras.update(set(root.attrib)-{"Id","ID","DateRange1","DateRange2","name"})
    rows = []
    matches = units = differences = 0
    for i, record in enumerate(records,1):
        ids = {record.get(k) for k in ("Id","ID") if record.get(k)}
        issues = []
        if ids and ids != {expected}:
            issues.append("currency_mismatch")
        elif not ids:
            issues.append("missing_currency_id")
        else:
            matches += 1
        extras.update(set(record.attrib)-{"Id","ID","Date"})
        extras.update(e.tag for e in record if e.tag not in fields)
        if any(len(record.findall(k)) > 1 or any(len(e) for e in record.findall(k)) for k in fields):
            raise FxError("Неоднозначная структура полей Record")
        day = effective_day(record.get("Date"), info, issues)
        n = nominal(record.findtext("Nominal"), issues)
        value = number(record.findtext("Value"), "rate", issues)
        unit = None
        if n and n > 0 and value is not None:
            with localcontext() as ctx:
                ctx.prec = max(40, len(value.as_tuple().digits)+12)
                unit = value/n
        if record.find("VunitRate") is not None:
            units += 1
            reported = number(record.findtext("VunitRate"), "unit", issues)
            if reported is not None and unit is not None and not unit_matches(reported, n, value):
                differences += 1
                issues.append("unit_mismatch")
        rows.append(dict(row_no=i, code=info["currency"], day=day, nominal=n, value=value,
                         unit=unit, issues=issues))
    if (not root_ids and matches != len(records)) or (not matches and any(
            "currency_mismatch" in r["issues"] for r in rows)):
        raise FxError("Не удалось подтвердить валюту объекта")
    dates = Counter(r["day"] for r in rows if r["day"] is not None)
    for row in rows:
        if dates[row["day"]] > 1:
            row["issues"].append("duplicate_date")
    encoding = re.search(br"""encoding\s*=\s*['"]([\w.-]+)""",payload[:200],re.I)
    ns = [r["nominal"] for r in rows if r["nominal"] is not None]
    info.update(encoding=encoding[1].decode() if encoding else "auto",
                root=root.tag, root_attributes=root.attrib, record_attributes=sorted(records[0].attrib),
                elements=sorted({e.tag for r in records for e in r}), extras=sorted(extras),
                first=min(dates,default=None), last=max(dates,default=None),
                min_nominal=min(ns,default=None), max_nominal=max(ns,default=None),
                rows_read=len(rows), errors=sum(bool(r["issues"]) for r in rows),
                issue_counts=dict(Counter(issue for r in rows for issue in r["issues"])),
                vunit_count=units, unit_mismatches=differences,
                sample=[(r["day"],r["nominal"],r["value"]) for r in rows[:2]])
    return rows


def write_rates(attempt, rows):
    attempt.connection.execute(text("""
        INSERT INTO staging.fx_rates
          (load_id,row_no,currency_code,effective_day,nominal,rate_value,published_at,valid,issues)
        VALUES (:load,:row_no,:code,:day,:nominal,:value,NULL,:valid,CAST(:issues AS jsonb))
    """), [dict(row, load=attempt.load_id, valid=not row["issues"], issues=json.dumps(row["issues"]))
           for row in rows])
    attempt.rows_written = attempt.connection.scalar(text(
        "SELECT count(*) FROM staging.fx_rates WHERE load_id=:id"), {"id":attempt.load_id})
    if attempt.rows_written != len(rows):
        raise FxError("Неполная запись XML")


def load_fx(engine, source, code, year, session, *, dry_run=False):
    started = perf_counter()
    info = request_info(source,code,year)
    key = info["object_key"]
    info.update(source=source.source_code, load_id=None, artifact_id=None, http=None,
                rows_written=0, status="failed")
    payload = b""

    def prepare(load_id, conn=None):
        nonlocal payload
        info["load_id"] = load_id
        response = fetch(session,info["url"],source)
        payload = response.body
        info.update(http=response.status, content_type=response.content_type, size=len(payload),
                    sha256=hashlib.sha256(payload).hexdigest(), received_at=response.received.isoformat())
        if ("text/html" in response.content_type.lower() or
                re.search(br"<(?:!doctype\s+html|html\b)", payload[:1024], re.I)):
            raise FxError("Получена HTML-страница")
        if load_id is not None:
            info["artifact_id"] = store_original(
                conn,load_id,source.source_code,key,info["sha256"],source.schema_version,
                payload,"application/xml",received_at=response.received)
        return info["artifact_id"]

    try:
        if dry_run:
            prepare(None)
            parse(payload,info)
            info["status"] = "dry-run"
        else:
            with loading(engine,source.source_code,key,prepare=prepare) as attempt:
                attempt.skipped = already_loaded(attempt.connection,attempt.artifact_id,
                                                 source.source_code,key,info["sha256"])
                rows = parse(payload,info)
                attempt.rows_read = len(rows)
                if not attempt.skipped:
                    write_rates(attempt,rows)
            info.update(status="skipped" if attempt.skipped else "success",
                        rows_written=attempt.rows_written)
        if info["extras"] or info["errors"]:
            log.warning("%s: дополнительных полей %d, строк с ошибками %d",
                        key,len(info["extras"]),info["errors"])
    except Exception as exc:
        if isinstance(exc, FetchError):
            info["http"] = exc.status
        info["error"] = str(exc) if isinstance(exc,(FxError,FetchError)) else type(exc).__name__
        log.error("%s: %s",key,info["error"],extra={"load_id":info["load_id"]})
    info["seconds"] = round(perf_counter()-started,4)
    return info
