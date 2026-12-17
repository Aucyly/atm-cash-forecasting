-- psql -v ids=5,6. Строго одна опубликованная версия на каждый выбранный год.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL jit=off;
WITH chosen AS (
    SELECT l.load_id,substring(l.object_key FROM 'consultant([0-9]{4})[.]json$') AS y
    FROM metadata.load_log l WHERE l.load_id=ANY(string_to_array(:'ids',',')::bigint[])
      AND l.source_code='github_d10xa_consultant' AND l.status='success'
      AND EXISTS (SELECT FROM core.calendar_flags f WHERE f.load_id=l.load_id)
)
SELECT count(*)>0 AND count(*)=cardinality(string_to_array(:'ids',','))
       AND count(*)=count(DISTINCT y) AS valid_ids FROM chosen \gset
\if :valid_ids
\else
    DO $$ BEGIN RAISE EXCEPTION 'Choose one published load per year'; END $$;
\endif

-- Последний полный запуск по данным операционной витрины.
SELECT o.operation_id AS load_id,o.quality_run_id,o.rules_version,o.checks_total,
       o.checks_total-o.checks_failed-o.checks_warned AS passed,o.checks_warned,o.checks_failed,
       o.quality_pair_status,q.details->>'decision' AS saved_decision
FROM mart.mart_operations o LEFT JOIN LATERAL (
    SELECT details FROM metadata.data_quality_log
    WHERE load_id=o.operation_id AND details->>'quality_run_id'=o.quality_run_id LIMIT 1
) q ON true
WHERE o.operation='load' AND o.operation_id=ANY(string_to_array(:'ids',',')::bigint[])
ORDER BY 1;

SELECT load_id,count(*) AS days,count(DISTINCT calendar_day) AS unique_days,
       min(calendar_day),max(calendar_day),count(published_at) AS known_publication,
       count(*) FILTER(WHERE in_holidays) AS holidays,
       count(*) FILTER(WHERE in_preholidays) AS preholidays,
       count(*) FILTER(WHERE in_nowork) AS nowork,
       count(*) FILTER(WHERE in_holidays OR in_preholidays OR in_nowork) AS marked,
       count(*) FILTER(WHERE NOT(in_holidays OR in_preholidays OR in_nowork)) AS ordinary,
       count(*) FILTER(WHERE in_holidays::int+in_preholidays::int+in_nowork::int>1) AS overlaps,
       count(*) FILTER(WHERE to_char(calendar_day,'MM-DD')='02-29') AS leap_days
FROM core.calendar_flags WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
GROUP BY ROLLUP(load_id) ORDER BY 1;

SELECT * FROM core.calendar_flags WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
AND in_holidays::int+in_preholidays::int+in_nowork::int>1 ORDER BY 1,2;

WITH s AS (SELECT * FROM staging.calendar_days WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])),
     f AS (SELECT * FROM core.calendar_flags WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])),
     a AS (SELECT load_id, ltrim(convert_from(payload,'UTF8'),chr(65279))::jsonb AS doc
           FROM metadata.load_log JOIN raw.artifacts USING(artifact_id,object_key,source_code)
           WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[]))
SELECT count(*) FILTER(WHERE f.load_id IS NULL) AS lost,
       count(*) FILTER(WHERE s.load_id IS NULL) AS extra,
       count(*) FILTER(WHERE (s.in_holidays,s.in_preholidays,s.in_nowork) IS DISTINCT FROM
                             (f.in_holidays,f.in_preholidays,f.in_nowork)) AS changed,
       count(*) FILTER(WHERE (f.in_holidays,f.in_preholidays,f.in_nowork) IS DISTINCT FROM
            ((a.doc->'holidays') ? to_char(f.calendar_day,'YYYY-MM-DD'),
             (a.doc->'preholidays') ? to_char(f.calendar_day,'YYYY-MM-DD'),
             (a.doc->'nowork') ? to_char(f.calendar_day,'YYYY-MM-DD'))) AS raw_mismatches
FROM s FULL JOIN f USING(load_id,calendar_day) LEFT JOIN a USING(load_id);

SELECT load_id,count(*) AS edges,count(DISTINCT (upstream,downstream)) AS unique_edges,
       sum(hashtextextended(t::text,0)) AS fingerprint
FROM metadata.data_lineage t WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
GROUP BY load_id ORDER BY 1;
SELECT count(*),sum(hashtextextended(t::text,0)) AS flags_fingerprint
FROM core.calendar_flags t WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[]);

-- Только проверка покрытия, без предположений о доступности сведений в прошлом.
WITH features AS MATERIALIZED (SELECT * FROM mart.mart_features),
chosen AS (SELECT * FROM core.calendar_flags WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])),
joined AS MATERIALIZED (
    SELECT m.*,f.load_id FROM features m LEFT JOIN chosen f ON f.calendar_day=m.value_day
)
SELECT (SELECT count(*) FROM features) AS original,count(*) AS positions,
       count(target) AS facts,count(*) FILTER(WHERE is_gap) AS gaps,
       count(*) FILTER(WHERE is_blind) AS blind,count(*) FILTER(WHERE target=0) AS zeros,
       count(*) FILTER(WHERE load_id IS NULL) AS no_calendar,
       count(*)-count(DISTINCT (atm_id,value_day)) AS duplicates,
       (SELECT count(*) FROM (SELECT atm_id,value_day,target,is_gap,is_blind FROM features
                              EXCEPT ALL SELECT atm_id,value_day,target,is_gap,is_blind FROM joined) d)
         AS lost_or_changed,
       sum(target) IS NOT DISTINCT FROM (SELECT sum(target) FROM features) AS same_sum
FROM joined;
COMMIT;
