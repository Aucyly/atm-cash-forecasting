\set ON_ERROR_STOP on
\pset pager off
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- Без параметров выбирается последний полный запуск. Можно задать пару load_id.
\if :{?quality_run_id}
\else
  \set quality_run_id ''
\endif
\if :{?train_id}
  \set pair_filter true
\else
  \set pair_filter false
  \set train_id 0
  \set test_id 0
\endif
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
       AND bool_or(scope='train') AND bool_or(scope='test')
       AND bool_and((
          details->'dry_run'='false'::jsonb
          AND nullif(details->>'signature','') IS NOT NULL
          AND nullif(details->>'rules_version','') IS NOT NULL
          AND scope IN ('train','test','pair')
          AND loads->'train' <> loads->'test'
          AND loads->(CASE WHEN scope='pair' THEN 'train' ELSE scope END)=to_jsonb(load_id)
          AND details->'load_id'=to_jsonb(load_id)
          AND details->>'status'=status AND details->>'rule_code'=rule_code
          AND manifest ? (scope || ':' || rule_code)
          AND details->'total'=to_jsonb(CASE WHEN jsonb_typeof(manifest)='array'
                                            THEN jsonb_array_length(manifest) END)
       ) IS TRUE)
)
SELECT coalesce(nullif(:'quality_run_id',''), latest.rid,'') AS quality_run_id,
       EXISTS (SELECT FROM complete_runs WHERE rid=coalesce(nullif(:'quality_run_id',''),latest.rid))
           AS run_complete
FROM (SELECT (SELECT rid FROM complete_runs
              WHERE NOT :pair_filter OR loads=jsonb_build_object(
                    'train', :'train_id'::bigint,'test', :'test_id'::bigint)
              ORDER BY last_id DESC LIMIT 1) AS rid) latest \gset

WITH summary AS (
    SELECT count(*) AS total, count(*) FILTER(WHERE status='pass') AS passed,
           count(*) FILTER(WHERE status='warn') AS warnings,
           count(*) FILTER(WHERE status='fail') AS failures,
           :'run_complete'::boolean AS complete
    FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
)
SELECT :'quality_run_id' AS quality_run_id, *,
       CASE WHEN complete IS NOT TRUE OR failures>0 THEN 'blocked'
            WHEN warnings>0 THEN 'allowed_with_warnings' ELSE 'allowed' END AS recorded_decision
FROM summary;

SELECT DISTINCT details->'loads' AS loads, details->>'rules_version' AS version,
       details->>'started_at' AS started_at, details->>'seconds' AS seconds
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id';

SELECT category, count(*) AS checks, count(*) FILTER (WHERE status='pass') AS passed,
       count(*) FILTER (WHERE status='warn') AS warnings, count(*) FILTER (WHERE status='fail') AS failures
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
GROUP BY category ORDER BY category;

SELECT details->>'scope' AS scope,rule_code,category,status,details->>'checked' AS checked,
       failed_count,details->>'unit' AS unit
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
ORDER BY check_id;

SELECT details->>'scope' AS scope,rule_code,status,failed_count,action_taken
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
AND status IN ('warn','fail') ORDER BY status,check_id;

SELECT details->>'scope' AS scope,failed_count AS missing_days,
       details->'metrics'->>'affected' AS affected_atms,
       details->'metrics'->>'intervals' AS intervals,
       details->'metrics'->>'longest' AS longest_days
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
AND rule_code='gaps' ORDER BY load_id;

SELECT rule_code,details->>'checked' AS checked,failed_count,details->'metrics' AS diagnostics
FROM metadata.data_quality_log WHERE details->>'quality_run_id'=:'quality_run_id'
AND rule_code IN ('horizon_dates','horizon_known','history','short_window','empty_window')
ORDER BY check_id;
COMMIT;
