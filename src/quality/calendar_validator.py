"""Независимый запуск контроля на каждый выбранный календарный объект."""
import re
from time import perf_counter

from sqlalchemy import text

from src.metadata import quality_log
from src.quality.calendar_rules import measure, signature
from src.quality.results import Run
from src.utils.database import transaction


def select_years(conn, source, ids):
    lo, hi = conn.execute(text("SELECT min(calendar_day),max(calendar_day) FROM core.dim_calendar")).one()
    archive = set(range(lo.year, hi.year+1)) if lo else set()
    rows = conn.execute(text("""
        SELECT load_id,object_key,status FROM metadata.load_log
        WHERE source_code=:code ORDER BY load_id
    """), {"code":source.source_code})
    known, latest = {}, {}
    for load, key, status in rows:
        match = re.fullmatch(r"consultant([0-9]{4})\.json", key)
        if match and int(match[1]):
            year = int(match[1])
            known[load] = year
            if status == "success":
                latest[year] = load
    if ids is None:
        if archive-latest.keys():
            raise ValueError("Нет успешных загрузок для всего диапазона")
        ids = [latest[y] for y in sorted(archive)]
    if not ids or any(i not in known for i in ids):
        raise ValueError("Нужны идентификаторы календарных загрузок")
    if len({known[i] for i in ids}) != len(ids):
        raise ValueError("Выберите одну версию каждого года")
    return {i:known[i] for i in ids}, archive, set(latest)


def validate(engine, source, policy, ids=None, *, dry_run=False):
    runs = []
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        selected, archive, available = select_years(conn, source, ids)
        for load, year in selected.items():
            start = perf_counter()
            run = Run({"calendar":load}, policy["version"], signature(policy, source), dry_run)
            run.results = list(measure(conn, source, policy, load, year, archive, available))
            run.seconds = round(perf_counter()-start, 4)
            if not dry_run:
                quality_log.save(conn, run, policy)
            runs.append((year,run))
    return runs
