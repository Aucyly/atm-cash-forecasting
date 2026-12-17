CREATE OR REPLACE VIEW mart.mart_features AS
WITH facts AS (
    SELECT atm_id, min(value_day) AS lo, max(value_day) AS last_fact
    FROM core.fact_withdrawals GROUP BY atm_id
), bounds AS (
    -- После последнего факта история продолжается только до ближайшего blind.
    SELECT f.atm_id, f.lo, coalesce(min(p.start_day)-1, f.last_fact) AS hi
    FROM facts f LEFT JOIN core.forecast_periods p
      ON p.atm_id=f.atm_id AND p.purpose='blind' AND p.start_day>f.last_fact
    GROUP BY f.atm_id, f.lo, f.last_fact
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
WITH entries AS (
    SELECT check_id, load_id, status, rule_code, details,
           details->>'quality_run_id' AS rid, details->>'scope' AS scope,
           details->'loads' AS loads, details->'manifest' AS manifest
    FROM metadata.data_quality_log
    WHERE nullif(details->>'quality_run_id','') IS NOT NULL
), complete_runs AS (
    -- Сначала проверяем весь UUID, до разделения результатов по операциям.
    SELECT rid, max(check_id) AS last_id, min(details->>'rules_version') AS rules_version,
           (array_agg(loads))[1] AS loads,
           CASE WHEN bool_or(status='fail') THEN 'fail'
                WHEN bool_or(status='warn') THEN 'warn' ELSE 'pass' END AS pair_status
    FROM entries
    GROUP BY rid
    HAVING count(DISTINCT loads)=1 AND count(DISTINCT manifest)=1
       AND count(DISTINCT details->>'rules_version')=1
       AND count(DISTINCT details->>'signature')=1
       AND count(DISTINCT (scope,rule_code))=count(*)
       AND count(*)=max(CASE WHEN jsonb_typeof(manifest)='array'
                               THEN jsonb_array_length(manifest) END)
       AND ((bool_or(scope='train') AND bool_or(scope='test')
             AND bool_and((scope IN ('train','test','pair')
                           AND loads->'train' <> loads->'test') IS TRUE))
            OR bool_and((scope IN ('calendar','fx') AND details->>'source_type'=scope
                         AND loads=jsonb_build_object(coalesce(scope,''),load_id)) IS TRUE))
       AND bool_and((
          details->'dry_run'='false'::jsonb
          AND nullif(details->>'signature','') IS NOT NULL
          AND nullif(details->>'rules_version','') IS NOT NULL
          AND loads->(CASE WHEN scope='pair' THEN 'train' ELSE scope END)=to_jsonb(load_id)
          AND details->'load_id'=to_jsonb(load_id)
          AND details->>'status'=status AND details->>'rule_code'=rule_code
          AND manifest ? (scope || ':' || rule_code)
          AND details->'total'=to_jsonb(CASE WHEN jsonb_typeof(manifest)='array'
                                            THEN jsonb_array_length(manifest) END)
       ) IS TRUE)
), quality AS (
    -- Один результат на операцию, даже если партнёр по проверке менялся.
    SELECT DISTINCT ON (e.load_id) e.load_id, r.rid, r.rules_version, r.loads, r.pair_status,
           count(*) AS checks_total, count(*) FILTER (WHERE e.status='fail') AS checks_failed,
           count(*) FILTER (WHERE e.status='warn') AS checks_warned
    FROM entries e JOIN complete_runs r USING (rid)
    GROUP BY e.load_id, r.last_id, r.rid, r.rules_version, r.loads, r.pair_status
    ORDER BY e.load_id, r.last_id DESC
)
SELECT 'load'::text AS operation, l.load_id AS operation_id, l.started_at, l.finished_at,
       l.status, l.error_message, coalesce(q.checks_total,0) AS checks_total,
       coalesce(q.checks_failed,0) AS checks_failed,
       q.rid AS quality_run_id, q.rules_version, q.loads AS quality_loads,
       q.pair_status AS quality_pair_status, coalesce(q.checks_warned,0) AS checks_warned
FROM metadata.load_log l LEFT JOIN quality q USING (load_id)
UNION ALL
SELECT 'forecast', run_id, started_at, finished_at, status, error_message, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL
FROM core.forecast_runs;
