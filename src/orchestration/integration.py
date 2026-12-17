"""Сверка дневной шкалы с выбранными версиями, без вывода наблюдений."""
from sqlalchemy import text

from .session import Blocked

CHECK = text("""
WITH rates AS MATERIALIZED (
    SELECT * FROM core.fx_rates WHERE load_id=ANY(:fx)
), daily AS MATERIALIZED (
    SELECT d.calendar_day, c.code, q.effective_day
    FROM core.dim_calendar d CROSS JOIN unnest(CAST(:codes AS text[])) c(code)
    LEFT JOIN LATERAL (
        SELECT effective_day FROM rates
        WHERE currency_code=c.code AND effective_day<=d.calendar_day
        ORDER BY effective_day DESC LIMIT 1
    ) q ON true
), coverage AS (
    SELECT calendar_day, count(effective_day) AS currencies FROM daily GROUP BY calendar_day
), joined AS MATERIALIZED (
    SELECT m.*, f.calendar_day AS flag_day, r.currencies
    FROM mart.mart_features m
    LEFT JOIN core.calendar_flags f ON f.calendar_day=m.value_day AND f.load_id=ANY(:calendar)
    LEFT JOIN coverage r ON r.calendar_day=m.value_day
    -- Пустые даты только из validation/operational не являются исходными наблюдениями.
    WHERE m.has_fact OR m.is_gap OR m.is_blind
), src AS MATERIALIZED (
    SELECT atm_id,value_day,split,target FROM staging.withdrawals WHERE load_id=ANY(:bank)
), compared AS (
    SELECT count(*) FILTER (WHERE s.atm_id IS NULL OR m.atm_id IS NULL
             OR s.target IS DISTINCT FROM m.target OR m.is_blind IS DISTINCT FROM (s.target IS NULL)
             OR s.split IS DISTINCT FROM f.split AND s.target IS NOT NULL
             OR s.target IS DISTINCT FROM f.target) AS lost_or_changed
    FROM src s FULL JOIN (SELECT * FROM joined WHERE NOT is_gap) m USING(atm_id,value_day)
    LEFT JOIN core.fact_withdrawals f ON f.atm_id=s.atm_id AND f.value_day=s.value_day
)
SELECT count(DISTINCT atm_id) AS atms, count(*) AS positions, count(target) AS facts,
       count(*) FILTER(WHERE is_gap) AS gaps, count(*) FILTER(WHERE is_blind) AS blind,
       count(*) FILTER(WHERE target=0) AS zeros,
       count(*)-count(DISTINCT (atm_id,value_day)) AS duplicates,
       count(*) FILTER(WHERE flag_day IS NULL OR currencies IS DISTINCT FROM :n) AS uncovered,
       (SELECT lost_or_changed FROM compared) AS lost_or_changed,
       (SELECT count(*) FROM core.dim_calendar) AS dates,
       (SELECT count(*) FROM core.forecast_periods WHERE purpose='blind') AS periods,
       (SELECT count(*) FROM rates) AS quotes,
       (SELECT count(*) FROM daily) AS daily_positions,
       (SELECT count(*) FROM daily WHERE effective_day IS NULL) AS missing_quotes,
       (SELECT count(*) FROM core.calendar_flags WHERE load_id=ANY(:calendar)) AS flags
FROM joined
""")


def verify(db, versions, currencies):
    params = {name: [o["load_id"] for o in objects] for name, objects in versions.items()}
    with db.begin() as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.exec_driver_sql("SET LOCAL jit=off")
        result = dict(conn.execute(CHECK, dict(params, codes=list(currencies),
                                               n=len(currencies))).mappings().one())
    return result


def require_coverage(metrics, versions, horizon):
    if (any(metrics[k] for k in ("duplicates", "uncovered", "lost_or_changed", "missing_quotes"))
            or metrics["flags"] != metrics["dates"]
            or metrics["blind"] != metrics["periods"] * horizon
            or metrics["quotes"] != sum(o["rows"] for o in versions["fx"])):
        raise Blocked("Неполное покрытие или расхождение опубликованных данных")
