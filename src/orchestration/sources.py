"""Фиксация версий по ключу, схеме и фактическим байтам оригинала."""
from hashlib import file_digest

from sqlalchemy import text

from src.ingestion import calendar_loader, csv_loader, fx_loader
from .session import Blocked

VERSION = text("""
    SELECT l.load_id, l.artifact_id, a.sha256, l.rows_written AS rows,
           a.schema_version, a.sha256=encode(sha256(a.payload),'hex') AS verified
    FROM metadata.load_log l JOIN raw.artifacts a USING(artifact_id,source_code,object_key)
    WHERE l.source_code=:source AND l.object_key=:key AND l.status='success'
      AND (CAST(:digest AS text) IS NULL OR a.sha256=:digest)
    ORDER BY (SELECT max(t.load_id) FROM metadata.load_log t WHERE t.artifact_id=l.artifact_id
              AND t.status IN ('success','skipped')) DESC, l.load_id DESC LIMIT 1
""")


def lookup(db, source, key, digest=None):
    with db.connect() as conn:
        row = conn.execute(VERSION, dict(source=source.source_code, key=key,
                                         digest=digest)).mappings().first()
    if row and (not row.verified or row.schema_version != source.schema_version or not row.rows):
        raise Blocked("Несовместимая версия, счётчик или SHA-256 исходного объекта")
    return dict(row) if row else None


def specs(db, settings, kind):
    if kind == "bank":
        for split, key in settings.csv.keys.items():
            yield key, dict(split=split)
    elif kind == "calendar":
        for year in calendar_loader.years(db):
            yield settings.calendar.url.format(year=f"{year:04}").rsplit("/", 1)[1], dict(year=year)
    else:
        years = list(fx_loader.years(db))
        for code in settings.fx.currencies:
            for year in years:
                yield fx_loader.request_info(settings.fx, code, year)["object_key"], dict(year=year, code=code)


def resolve(db, source, kind, obj, apply, http):
    key = obj["object_key"]
    if kind == "bank":
        split = obj["split"]
        with source.files[split].open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
        row = lookup(db, source, key, digest)
        if not row and apply:
            result = csv_loader.load_csv(db, source, split)
            obj.update(attempt_id=result.load_id, attempt_status=result.status,
                       rows_read=result.rows_read, rows_added=result.rows_written)
            if result.status == "failed":
                raise Blocked(f"Ошибка загрузки CSV {split}")
            if result.digest != digest:
                raise Blocked("CSV изменился во время загрузки")
            row = lookup(db, source, key, digest)
        obj["sha256"] = digest
    elif http is None:
        row = lookup(db, source, key)
        if not row:
            raise Blocked(f"Нет успешной версии {key} для offline")
    else:
        if kind == "calendar":
            result = calendar_loader.load_year(db, source, obj["year"], http, dry_run=not apply)
        else:
            result = fx_loader.load_fx(db, source, obj["code"], obj["year"], http, dry_run=not apply)
        obj.update(attempt_id=result["load_id"], attempt_status=result["status"],
                   rows_read=result.get("rows_read", 0), rows_added=result["rows_written"],
                   http=result["http"])
        if result["status"] == "failed":
            raise Blocked(f"Ошибка получения или разбора {key}")
        obj["sha256"] = result["sha256"]
        row = lookup(db, source, key, result["sha256"])
    if row:
        obj.update(row, status="loaded" if obj.get("attempt_status") == "success" else "reused")
        if obj.get("attempt_status") == "success" and obj["attempt_id"] != obj["load_id"]:
            raise Blocked("Неоднозначная успешная версия")
    elif apply:
        raise Blocked("Попытке не соответствует успешная обработка оригинала")
    else:
        obj["status"] = "planned"
