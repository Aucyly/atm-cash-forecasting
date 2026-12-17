"""Атомарная публикация выбранных версий календаря с проверкой допуска."""
from collections import Counter

from sqlalchemy import text

from src.metadata import lineage, quality_log
from src.quality.calendar_rules import inputs, signature, snapshot
from src.quality.calendar_validator import select_years
from src.quality.results import decision
from src.utils.database import transaction


class Blocked(ValueError):
    pass


def gate(conn, source, policy, load, year):
    latest = quality_log.read_complete(conn, {"calendar":load}, policy, signature(policy, source))
    if not latest:
        raise Blocked(f"load_id={load}: нет полного актуального контроля")
    rid, results = latest
    counts = Counter(r.status for r in results)
    verdict = decision(counts)
    if verdict not in ("allowed", "allowed_with_warnings"):
        raise Blocked(f"load_id={load}: контроль выявил критические нарушения")
    metrics = {r.rule_code:r.metrics for r in results}
    link, rows, dim = inputs(conn, load, year)
    if (link["status"] != "success" or metrics["key"].get("year") != year
            or metrics["artifact"].get("snapshot") != snapshot(link, rows, dim)):
        raise Blocked(f"load_id={load}: версия или данные изменены")
    return dict(year=year, load_id=load, quality_run_id=rid, rules_version=policy["version"],
                total=len(results), counts={k:counts[k] for k in ("pass","warn","fail")},
                decision=verdict)


def compare(conn, load):
    row = conn.execute(text("""
        WITH s AS (SELECT * FROM staging.calendar_days WHERE load_id=:id),
             f AS (SELECT * FROM core.calendar_flags WHERE load_id=:id)
        SELECT count(f.calendar_day) AS existing,
               count(*) FILTER(WHERE f.calendar_day IS NULL) AS missing,
               count(*) FILTER(WHERE s.calendar_day IS NULL OR f.published_at IS NOT NULL OR
                  (f.calendar_day IS NOT NULL AND
                   (s.in_holidays,s.in_preholidays,s.in_nowork) IS DISTINCT FROM
                   (f.in_holidays,f.in_preholidays,f.in_nowork))) AS conflicts
        FROM s FULL JOIN f USING(calendar_day)
    """), {"id":load}).one()
    if row.conflicts:
        raise Blocked(f"load_id={load}: конфликтов календарной версии {row.conflicts}")
    return row


def publish(engine, source, policy, ids=None, *, dry_run=False):
    reports = []
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        if not dry_run:
            conn.exec_driver_sql("LOCK TABLE metadata.load_log IN SHARE UPDATE EXCLUSIVE MODE")
        selected, _, _ = select_years(conn, source, ids)
        for load, year in selected.items():
            report = gate(conn, source, policy, load, year)
            before = compare(conn, load)
            loads = {"calendar":load}
            edges = lineage.missing_edges(conn, loads)
            if not dry_run and (before.missing or edges):
                if before.missing:
                    conn.execute(text("""
                        INSERT INTO core.calendar_flags
                          (calendar_day,load_id,in_holidays,in_preholidays,in_nowork,published_at)
                        SELECT calendar_day,load_id,in_holidays,in_preholidays,in_nowork,NULL
                        FROM staging.calendar_days s WHERE s.load_id=:id
                          AND NOT EXISTS (SELECT FROM core.calendar_flags f
                              WHERE f.load_id=s.load_id AND f.calendar_day=s.calendar_day)
                    """), {"id":load})
                lineage.register(conn, edges)
                if compare(conn, load).missing or lineage.missing_edges(conn, loads):
                    raise Blocked("Неполная публикация")
            report.update(existing=before.existing, planned=before.missing,
                          added=0 if dry_run else before.missing,
                          lineage_existing=len(lineage.CALENDAR)-len(edges),
                          lineage_planned=len(edges), lineage_added=0 if dry_run else len(edges))
            reports.append(report)
    return reports
