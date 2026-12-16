CREATE OR REPLACE VIEW mart.mart_features AS
WITH bounds AS (
    SELECT atm_id, min(value_day) AS lo, max(value_day) AS hi
    FROM core.fact_withdrawals GROUP BY atm_id
), days AS (
    SELECT atm_id, lo+i AS value_day, true AS history, false AS blind
    FROM bounds CROSS JOIN LATERAL generate_series(0, hi-lo) i
    UNION ALL
    SELECT atm_id, start_day+i, false, purpose='blind'
    FROM core.forecast_periods CROSS JOIN generate_series(0,13) i
), grid AS (
    SELECT atm_id, value_day, bool_or(history) AS in_history, bool_or(blind) AS is_blind
    FROM days GROUP BY atm_id, value_day
)
SELECT g.atm_id, g.value_day, c.iso_weekday, f.target, f.target IS NOT NULL AS has_fact,
       g.is_blind, g.in_history AND f.target IS NULL AND NOT g.is_blind AS is_gap
FROM grid g LEFT JOIN core.fact_withdrawals f USING (atm_id, value_day)
LEFT JOIN core.dim_calendar c ON c.calendar_day=g.value_day;

CREATE OR REPLACE VIEW mart.mart_forecasting AS
WITH ranked AS (
    SELECT r.*, m.model_name, m.version,
           row_number() OVER (PARTITION BY period_id, model_name
                              ORDER BY finished_at DESC, run_id DESC) = 1 AS is_latest
    FROM core.forecast_runs r JOIN core.model_versions m USING (model_id)
    WHERE r.status='published'
)
SELECT r.run_id, r.period_id, p.atm_id, p.purpose, p.start_day, p.start_day+13 AS end_day,
       r.model_id, r.model_name, r.version, r.cutoff_at, r.finished_at, r.is_latest,
       s.horizon_day, p.start_day+(s.horizon_day-1) AS value_day, s.yhat, f.target,
       abs(s.yhat-f.target) AS absolute_error
FROM ranked r JOIN core.forecast_periods p USING (period_id)
JOIN core.forecasts s USING (run_id)
LEFT JOIN core.fact_withdrawals f ON f.atm_id=p.atm_id AND f.value_day=p.start_day+(s.horizon_day-1);

CREATE OR REPLACE VIEW mart.mart_operations AS
WITH quality AS (
    SELECT load_id, count(*) AS checks_total, count(*) FILTER (WHERE status='fail') AS checks_failed
    FROM metadata.data_quality_log GROUP BY load_id
)
SELECT 'load'::text AS operation, l.load_id AS operation_id, l.started_at, l.finished_at,
       l.status, l.error_message, coalesce(q.checks_total,0) AS checks_total,
       coalesce(q.checks_failed,0) AS checks_failed
FROM metadata.load_log l LEFT JOIN quality q USING (load_id)
UNION ALL
SELECT 'forecast', run_id, started_at, finished_at, status, error_message, NULL, NULL
FROM core.forecast_runs;
