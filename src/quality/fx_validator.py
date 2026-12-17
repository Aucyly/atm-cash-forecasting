"""Выбор и атомарная регистрация независимых валютных проверок."""
import re
from time import perf_counter

from sqlalchemy import text

from src.ingestion.fx_loader import request_info
from src.metadata import quality_log
from src.quality.fx_rules import context, measure, signature
from src.quality.results import Run
from src.utils.database import transaction


def select_periods(conn, source, ids):
    years = conn.scalars(text("SELECT DISTINCT extract(year FROM calendar_day)::int "
                              "FROM core.dim_calendar ORDER BY 1")).all()
    required = {request_info(source,c,y)["object_key"] for c in source.currencies for y in years}
    known, latest = {}, {}
    for load,key,status in conn.execute(text("""
        SELECT load_id,object_key,status FROM metadata.load_log
        WHERE source_code=:code ORDER BY load_id
    """), {"code":source.source_code}):
        match = re.fullmatch(r"cbr_([A-Z]{3})_([0-9]{4})(?:-.+)?[.]xml",key)
        if not match or match[1] not in source.currencies or not int(match[2]):
            continue
        info = request_info(source,match[1],int(match[2]))
        known[load] = info
        if status=="success" and info["object_key"]==key:
            latest[key] = load
    missing = required-latest.keys()
    if ids is None:
        if missing:
            raise ValueError("Нет всех требуемых валютных загрузок")
        ids = [latest[k] for k in sorted(required)]
    if not ids or any(i not in known for i in ids):
        raise ValueError("Неизвестный валютный объект")
    # Интервалы определяются границами внутри года в текущей конфигурации.
    if len({(known[i]["currency"],known[i]["year"]) for i in ids})!=len(ids):
        raise ValueError("Конфликт выбранных версий одной валюты за год")
    return {i:known[i] for i in ids},missing


def validate(engine, source, policy, ids=None, *, dry_run=False):
    runs = []
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        selected,missing = select_periods(conn,source,ids)
        for load,info in selected.items():
            start = perf_counter()
            run = Run({"fx":load},policy["version"],signature(policy,source),dry_run)
            run.summaries["object"] = context(info)
            run.results = list(measure(conn,source,policy,load,info,missing))
            run.seconds = round(perf_counter()-start,4)
            if not dry_run:
                quality_log.save(conn,run,policy)
            runs.append(run)
    return runs
