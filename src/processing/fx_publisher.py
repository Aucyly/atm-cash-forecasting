"""Публикация выбранных котировок и происхождения в одном снимке."""
from collections import Counter

from sqlalchemy import text

from src.metadata import lineage, quality_log
from src.quality.fx_rules import context, inputs, signature
from src.quality.fx_validator import select_periods
from src.quality.results import decision
from src.utils.database import transaction


class Blocked(ValueError):
    pass


def gate(conn, source, policy, load, info):
    obj = context(info)
    latest = quality_log.read_complete(conn,{"fx":load},policy,signature(policy,source),
                                       context=dict(source_type="fx",**obj))
    if not latest:
        raise Blocked(f"load_id={load}: нет полного актуального контроля")
    rid,results = latest
    counts = Counter(r.status for r in results)
    verdict = decision(counts)
    if verdict not in ("allowed","allowed_with_warnings"):
        raise Blocked(f"load_id={load}: критические нарушения")
    link,_,_,_,snapshot = inputs(conn,load,info)
    checked = next(r.metrics for r in results if r.rule_code=="artifact")
    if link.status!="success" or checked.get("snapshot")!=snapshot:
        raise Blocked(f"load_id={load}: проверенные данные изменились")
    return dict(**obj, load_id=load, decision=verdict, quality_run_id=rid,
                rules_version=policy["version"], total=len(results),
                counts={k:counts[k] for k in ("pass","warn","fail")})


def compare(conn, load):
    stats = conn.execute(text("""
        WITH s AS (SELECT * FROM staging.fx_rates WHERE load_id=:id),
             f AS (SELECT * FROM core.fx_rates WHERE load_id=:id)
        SELECT count(f.load_id) AS existing,count(*) FILTER(WHERE f.load_id IS NULL) AS missing,
               count(*) FILTER(WHERE s.load_id IS NULL OR (f.load_id IS NOT NULL AND
                   (s.nominal,s.rate_value,s.published_at) IS DISTINCT FROM
                   (f.nominal,f.rate_value,f.published_at))) AS conflicts
        FROM s FULL JOIN f USING(currency_code,effective_day)
    """), {"id":load}).one()
    if stats.conflicts:
        raise Blocked(f"load_id={load}: конфликтов котировок {stats.conflicts}")
    return stats


def publish(engine, source, policy, ids=None, *, dry_run=False):
    reports = []
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        if not dry_run:
            conn.exec_driver_sql("LOCK TABLE metadata.load_log IN SHARE UPDATE EXCLUSIVE MODE")
        selected,_ = select_periods(conn,source,ids)
        for load,info in selected.items():
            report = gate(conn,source,policy,load,info)
            before = compare(conn,load)
            edges = lineage.missing_edges(conn,{"fx":load})
            if not dry_run and (before.missing or edges):
                if before.missing:
                    conn.execute(text("""
                        INSERT INTO core.fx_rates
                            (currency_code,effective_day,load_id,nominal,rate_value,published_at)
                        SELECT currency_code,effective_day,load_id,nominal,rate_value,NULL
                        FROM staging.fx_rates s WHERE s.load_id=:id AND NOT EXISTS (
                            SELECT FROM core.fx_rates f WHERE (f.currency_code,f.effective_day,f.load_id)
                                =(s.currency_code,s.effective_day,s.load_id))
                    """), {"id":load})
                lineage.register(conn,edges)
                if compare(conn,load).missing or lineage.missing_edges(conn,{"fx":load}):
                    raise Blocked("Неполная публикация")
            report.update(existing=before.existing,planned=before.missing,
                          added=0 if dry_run else before.missing,
                          lineage_existing=len(lineage.FX)-len(edges),lineage_planned=len(edges),
                          lineage_added=0 if dry_run else len(edges))
            reports.append(report)
    return reports
