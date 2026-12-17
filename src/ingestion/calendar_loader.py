"""Независимая загрузка одного года consultant из JSON."""
import hashlib
import json
import logging
import re
from calendar import isleap
from collections import Counter
from datetime import date, timedelta
from time import perf_counter

from sqlalchemy import text

from src.ingestion.artifacts import already_loaded, store_original
from src.ingestion.http_client import FetchError, fetch
from src.metadata.load_log import loading

log = logging.getLogger(__name__)


class CalendarError(ValueError):
    pass


def years(engine):
    with engine.connect() as conn:
        lo, hi = conn.execute(text(
            "SELECT min(calendar_day),max(calendar_day) FROM core.dim_calendar"
        )).one()
    if lo is None:
        raise CalendarError("Пустая шкала core.dim_calendar, укажите --year")
    return range(lo.year, hi.year+1)


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise CalendarError("Дублирование ключа JSON")
    return obj


def invalid_constant(_):
    raise CalendarError("Недопустимая константа JSON")


def parse(payload, year, fields):
    doc = json.loads(payload.decode("utf-8-sig"), object_pairs_hook=unique_keys,
                     parse_constant=invalid_constant)
    if not isinstance(doc, dict):
        raise CalendarError("Ожидался объект JSON")
    if "nowork2020" in doc:
        raise CalendarError("Несовместимая версия nowork2020")
    counts, dates = {}, {}
    for key in fields:
        if not isinstance(doc.get(key), list):
            raise CalendarError(f"Отсутствует обязательный массив {key}")
        counts[key] = len(doc[key])
        dates[key] = Counter()
        for value in doc[key]:
            if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                raise CalendarError(f"Неверный формат даты в {key}")
            try:
                day = date.fromisoformat(value)
            except ValueError:
                raise CalendarError(f"Несуществующая дата в {key}") from None
            if day.year != year:
                raise CalendarError(f"Дата другого года в {key}")
            dates[key][day] += 1

    rows, overlaps = [], []
    marked = 0
    for i in range(365+isleap(year)):
        day = date(year, 1, 1)+timedelta(days=i)
        flags = {key: day in dates[key] for key in fields}
        marked += any(flags.values())
        if sum(flags.values()) > 1:
            overlaps.append(day.isoformat())
        issues = ["duplicate_"+key for key in fields if dates[key][day] > 1]
        rows.append(dict(n=i+1, day=day, **flags, issues=json.dumps(issues)))
    return rows, dict(**counts, rows_read=sum(counts.values()), generated=len(rows),
                      marked=marked, ordinary=len(rows)-marked, overlaps=len(overlaps),
                      overlap_dates=" ".join(overlaps), extra_fields=len(doc.keys()-set(fields)),
                      duplicates=sum(counts[k]-len(dates[k]) for k in fields))


def write_days(attempt, rows):
    attempt.connection.execute(text("""
        INSERT INTO staging.calendar_days
          (load_id,row_no,calendar_day,in_holidays,in_preholidays,in_nowork,valid,issues)
        VALUES (:load,:n,:day,:holidays,:preholidays,:nowork,true,CAST(:issues AS jsonb))
    """), [dict(row, load=attempt.load_id) for row in rows])
    attempt.rows_written = attempt.connection.scalar(text(
        "SELECT count(*) FROM staging.calendar_days WHERE load_id=:id"
    ), {"id": attempt.load_id})
    if attempt.rows_written != len(rows):
        raise CalendarError("Неполный год")


def load_year(engine, source, year, session, *, dry_run=False):
    started = perf_counter()
    if not 1 <= year <= 9999:
        raise CalendarError("Недопустимый год")
    url = source.url.format(year=f"{year:04}")
    key = url.rsplit("/", 1)[1]
    result = dict(year=year, object_key=key, url=url, load_id=None, artifact_id=None,
                  http=None, rows_written=0, status="failed")
    payload = b""

    def prepare(load_id, conn=None):
        nonlocal payload
        result["load_id"] = load_id
        response = fetch(session, url, source)
        payload = response.body
        result.update(http=response.status, size=len(payload), received_at=response.received.isoformat(),
                      etag=response.etag, last_modified=response.modified,
                      sha256=hashlib.sha256(payload).hexdigest())
        if payload.lstrip().removeprefix(b"\xef\xbb\xbf").lstrip().startswith(b"<"):
            raise CalendarError("Вместо JSON получена разметка")
        if load_id is not None:
            result["artifact_id"] = store_original(
                conn, load_id, source.source_code, key, result["sha256"],
                source.schema_version, payload, "application/json", received_at=response.received)
        return result["artifact_id"]

    def analyze():
        rows, summary = parse(payload, year, source.required_fields)
        result.update(summary)
        if summary["duplicates"] or summary["extra_fields"]:
            log.warning("Календарь %d, повторов %d, дополнительных полей %d",
                        year, summary["duplicates"], summary["extra_fields"])
        return rows

    try:
        if dry_run:
            prepare(None)
            analyze()
            result["status"] = "dry-run"
        else:
            with loading(engine, source.source_code, key, prepare=prepare) as attempt:
                attempt.skipped = already_loaded(attempt.connection, attempt.artifact_id,
                                                 source.source_code, key, result["sha256"])
                rows = analyze()
                attempt.rows_read = result["rows_read"]
                if not attempt.skipped:
                    write_days(attempt, rows)
            result.update(status="skipped" if attempt.skipped else "success",
                          rows_written=attempt.rows_written)
    except Exception as exc:
        if isinstance(exc, FetchError):
            result["http"] = exc.status
        result["error"] = str(exc) if isinstance(exc, (FetchError, CalendarError)) else type(exc).__name__
        log.error("Календарь %d: %s", year, result["error"], extra={"load_id": result["load_id"]})
    result["seconds"] = round(perf_counter()-started, 3)
    return result
