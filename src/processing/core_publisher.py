"""Публикация одной допущенной пары версий из staging."""
import logging
from uuid import UUID

from sqlalchemy import text

from src.metadata import lineage, quality_log
from src.quality import rules
from src.quality.validator import select_loads
from src.utils.database import transaction

log = logging.getLogger(__name__)


class Blocked(ValueError):
    """Диагностика без параметров наблюдений."""


def inspect_source(conn, loads, policy, source, results):
    checks = {(r.scope, r.rule_code): r for r in results}
    h = policy["horizon"]
    if h != 14:
        raise Blocked("Витрины рассчитаны на горизонт 14 дней")
    if conn.scalar(rules.OVERLAP, loads):
        raise Blocked("Пересечение устройств train и test")
    stats = {}
    for split, load in loads.items():
        lo, hi = policy["archive"][split]
        params = dict(id=load, split=split, source=source.source_code, key=source.keys[split],
                      allowed=policy["allowed_splits"], lo=lo, hi=hi, pattern=policy["id_pattern"],
                      horizon=h, window=policy["window"])
        link = conn.execute(rules.LINKS, params).one()
        s = conn.execute(rules.PROFILE, params).one()
        devices = conn.execute(rules.CALENDAR, params).all()
        stats[split] = s
        amounts = checks[split, "amounts"]
        gaps = checks[split, "gaps"]
        if (not link.identity_ok or not link.hash_ok or not s.rows
                or link.artifact_id != checks[split, "identity_ok"].metrics["artifact_id"]
                or not (s.rows == link.rows_read == link.rows_written == amounts.checked
                        == checks[split, "written_ok"].metrics["actual"])
                or (s.first_day, s.last_day) != (lo, hi)
                or s.zeros != amounts.metrics["zeros"]
                or any(str(getattr(s, k)) != str(amounts.metrics[k]) for k in ("minimum", "maximum"))
                or any(s._mapping[k] for k in ("invalid", "inconsistent", "atm_null", "atm_blank",
                                               "day_null", "outside", "negative", "special",
                                               "split_mismatch", "bad_id", "bad_day", "bad_target"))
                or sum(d.days for d in devices) != s.rows
                or len(devices) != gaps.checked or sum(d.gaps for d in devices) != gaps.failed_count):
            raise Blocked(f"Источник {split} не соответствует сохранённому контролю")
        if split == "train":
            if s.nulls:
                raise Blocked("Пустой target в train")
            continue
        starts = [d.start_day for d in devices]
        dates = checks[split, "horizon_dates"]
        blanks = checks[split, "horizon_known"]
        if (any(d.unexpected or not d.history_days or d.horizon_days != h
                or d.expected_blanks != h or d.known_in_horizon for d in devices)
                or not (s.nulls == blanks.checked == blanks.metrics["expected_missing"] == h*len(starts))
                or dates.checked != len(starts) or dates.metrics["horizon"] != h
                or dates.metrics["starts"] != len(set(starts))
                or dates.metrics["first_start"] != str(min(starts))
                or dates.metrics["last_start"] != str(max(starts))):
            raise Blocked("Несогласованная история или прогнозный горизонт")
    if sum(s.atms for s in stats.values()) != checks["pair", "overlap"].checked:
        raise Blocked("Изменился состав выборок")
    return stats


# Один и тот же SELECT для планирования, вставки и проверки полноты.
MISSING = {
    "dim_atm": ("atm_id, first_load_id", """
        SELECT DISTINCT s.atm_id, s.load_id FROM staging.withdrawals s
        WHERE load_id IN (:train,:test)
          AND NOT EXISTS (SELECT FROM core.dim_atm a WHERE a.atm_id=s.atm_id)
    """),
    "dim_calendar": ("calendar_day", """
        SELECT CAST(:lo AS date)+i FROM generate_series(0, :days-1) i
        WHERE NOT EXISTS (SELECT FROM core.dim_calendar WHERE calendar_day=CAST(:lo AS date)+i)
    """),
    "fact_withdrawals": ("atm_id, value_day, target, split, load_id", """
        SELECT atm_id,value_day,target,split,load_id FROM staging.withdrawals s
        WHERE load_id IN (:train,:test) AND target IS NOT NULL
          AND NOT EXISTS (SELECT FROM core.fact_withdrawals f
                          WHERE (f.atm_id,f.value_day)=(s.atm_id,s.value_day))
    """),
    "forecast_periods": ("atm_id, start_day, purpose", """
        SELECT atm_id, start_day, 'blind' FROM (
            SELECT atm_id, max(value_day)-(:horizon-1) AS start_day
            FROM staging.withdrawals WHERE load_id=:test GROUP BY atm_id
        ) t WHERE NOT EXISTS (SELECT FROM core.forecast_periods p
            WHERE (p.atm_id,p.start_day,p.purpose)=(t.atm_id,t.start_day,'blind'))
    """),
}

CONFLICTS = text("""
    WITH batch AS MATERIALIZED (
        SELECT atm_id,value_day,target,split,load_id FROM staging.withdrawals
        WHERE load_id IN (:train,:test)
    )
    SELECT count(*) FROM batch b FULL JOIN core.fact_withdrawals f USING(atm_id,value_day)
    WHERE (f.load_id IN (:train,:test) AND f.load_id IS DISTINCT FROM b.load_id)
       OR (b.load_id IS NOT NULL AND f.load_id IS NOT NULL
           AND (b.target,b.split) IS DISTINCT FROM (f.target,f.split))
       OR (b.target IS NOT NULL AND EXISTS (
           SELECT FROM core.forecast_periods p WHERE p.purpose='blind' AND p.atm_id=b.atm_id
           AND b.value_day BETWEEN p.start_day AND p.start_day+(:horizon-1)))
""")


def plan(conn, params, loads):
    conflicts = conn.scalar(CONFLICTS, params)
    if conflicts:
        raise Blocked(f"Конфликты фактов или периодов: {conflicts}")
    counts = {name: conn.scalar(text(f"SELECT count(*) FROM ({sql}) missing"), params)
              for name, (_, sql) in MISSING.items()}
    edges = lineage.missing_edges(conn, loads)
    counts["data_lineage"] = len(edges)
    return counts, edges


def publish(engine, source, policy, train_id=None, test_id=None, *, dry_run=False):
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        if not dry_run:
            # До первого SELECT и фиксации снимка. Режим конфликтует сам с собой,
            # но совместим с обычным INSERT в журнал. Права UPDATE есть у atm_app.
            conn.exec_driver_sql("LOCK TABLE metadata.load_log IN SHARE UPDATE EXCLUSIVE MODE")
        conn.exec_driver_sql("SET LOCAL jit=off")
        try:
            loads = select_loads(conn, source, {"train": train_id, "test": test_id})
        except ValueError as exc:
            raise Blocked("Требуются две разные успешные загрузки") from exc
        decision = quality_log.publication_decision(conn, loads, policy, source)
        latest = quality_log.latest_complete(conn, loads, policy, source)
        rid = str(UUID(latest[0])) if latest else None
        log.info("Публикация %s, контроль %s, решение %s, dry_run=%s", loads, rid, decision, dry_run)
        if decision not in ("allowed", "allowed_with_warnings") or not latest:
            raise Blocked(f"blocked для {loads}, контроль {rid}")
        stats = inspect_source(conn, loads, policy, source, latest[1])
        first, last = conn.execute(text("SELECT min(calendar_day),max(calendar_day) FROM core.dim_calendar")).one()
        lo = min(d for d in [first, *(s.first_day for s in stats.values())] if d)
        hi = max(d for d in [last, *(s.last_day for s in stats.values())] if d)
        params = dict(**loads, lo=lo, days=(hi-lo).days+1, horizon=policy["horizon"])
        totals = dict(dim_atm=sum(s.atms for s in stats.values()), dim_calendar=params["days"],
                      fact_withdrawals=sum(s.known for s in stats.values()), forecast_periods=stats["test"].atms,
                      data_lineage=2*len(lineage.EDGES)+1)
        missing, edges = plan(conn, params, loads)
        existing = {k: total-missing[k] for k, total in totals.items()}
        if not dry_run and any(missing.values()):
            for name, (columns, sql) in MISSING.items():
                if missing[name]:
                    result = conn.execute(text(f"INSERT INTO core.{name} ({columns}) {sql}"), params)
                    if result.rowcount != missing[name]:
                        raise Blocked(f"Расхождение при записи {name}")
            lineage.register(conn, edges)
            if any(plan(conn, params, loads)[0].values()):
                raise Blocked("Неполный результат публикации")
    return dict(loads=loads, quality_run_id=rid, decision=decision, dry_run=dry_run,
                rows=sum(s.rows for s in stats.values()), known={k: s.known for k,s in stats.items()},
                calendar=[str(lo), str(hi)], conflicts=0, existing=existing, planned=missing,
                added={k: 0 if dry_run else n for k,n in missing.items()})
