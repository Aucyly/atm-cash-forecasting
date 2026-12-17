-- psql -v ids=5,6. Указывать только успешные версии, по одной на год.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT count(*) AS artifacts, count(*) FILTER(WHERE sha256=encode(sha256(payload),'hex')) AS hashes_ok
FROM raw.artifacts WHERE source_code='github_d10xa_consultant';

SELECT l.object_key,l.load_id,l.status,l.artifact_id,l.rows_read,l.rows_written,
       octet_length(a.payload) AS bytes,left(a.sha256,12) AS sha_prefix,
       (SELECT count(*) FROM staging.calendar_days d WHERE d.load_id=l.load_id) AS staged
FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id,source_code,object_key)
WHERE l.source_code='github_d10xa_consultant' ORDER BY l.load_id;

WITH chosen AS (
    SELECT l.*, substring(l.object_key FROM 'consultant([0-9]{4})[.]json$')::int AS y
    FROM metadata.load_log l WHERE l.load_id=ANY(string_to_array(:'ids',',')::bigint[])
      AND l.source_code='github_d10xa_consultant' AND status='success'
)
SELECT count(*)=cardinality(string_to_array(:'ids',',')) AND count(*)=count(DISTINCT y) AS valid_ids
FROM chosen \gset
\if :valid_ids
\else
    DO $$ BEGIN RAISE EXCEPTION 'Invalid load IDs or duplicate years'; END $$;
\endif

WITH selected AS (
    SELECT l.load_id,l.rows_read,l.rows_written,a.sha256,a.payload,
           substring(l.object_key FROM 'consultant([0-9]{4})[.]json$')::int AS y,
           ltrim(convert_from(a.payload,'UTF8'),chr(65279))::jsonb AS doc
    FROM metadata.load_log l JOIN raw.artifacts a USING(artifact_id,source_code,object_key)
    WHERE l.load_id=ANY(string_to_array(:'ids',',')::bigint[]) AND status='success'
), scale AS (
    SELECT s.*,make_date(y,1,1)+i AS day,i+1 AS n
    FROM selected s CROSS JOIN LATERAL generate_series(0,make_date(y,12,31)-make_date(y,1,1)) i
), staged AS (
    SELECT * FROM staging.calendar_days WHERE load_id IN (SELECT load_id FROM selected)
)
SELECT coalesce(s.load_id,d.load_id) AS id, count(d.row_no) AS days,
       min(d.calendar_day) AS first_day,max(d.calendar_day) AS last_day,
       count(d.row_no)-count(DISTINCT d.calendar_day) AS duplicates,
       count(*) FILTER(WHERE d.row_no IS NULL) AS missing,
       count(*) FILTER(WHERE s.n IS NULL) AS extra,
       count(*) FILTER(WHERE d.in_holidays) AS holidays,
       count(*) FILTER(WHERE d.in_preholidays) AS preholidays,
       count(*) FILTER(WHERE d.in_nowork) AS nowork,
       count(*) FILTER(WHERE d.in_holidays::int+d.in_preholidays::int+d.in_nowork::int>1) AS overlaps,
       count(*) FILTER(WHERE NOT (d.in_holidays OR d.in_preholidays OR d.in_nowork)) AS ordinary,
       count(*) FILTER(WHERE d.calendar_day=DATE '2020-02-29') AS leap_2020,
       count(*) FILTER(WHERE d.calendar_day=DATE '2021-11-03' AND d.in_preholidays AND d.in_nowork) AS both_nov3,
       count(*) FILTER(WHERE c.calendar_day IS NULL) AS outside_core,
       count(*) FILTER(WHERE NOT d.valid OR d.row_no IS DISTINCT FROM s.n OR
         (d.in_holidays,d.in_preholidays,d.in_nowork) IS DISTINCT FROM
         ((s.doc->'holidays') ? to_char(s.day,'YYYY-MM-DD'),
          (s.doc->'preholidays') ? to_char(s.day,'YYYY-MM-DD'),
          (s.doc->'nowork') ? to_char(s.day,'YYYY-MM-DD'))) AS mismatches,
       bool_and(s.rows_read=jsonb_array_length(s.doc->'holidays')+
           jsonb_array_length(s.doc->'preholidays')+jsonb_array_length(s.doc->'nowork'))
           AND max(s.rows_written)=count(d.row_no) AS counters_ok
FROM scale s FULL JOIN staged d ON s.load_id=d.load_id AND s.day=d.calendar_day
LEFT JOIN core.dim_calendar c ON c.calendar_day=d.calendar_day
GROUP BY 1 ORDER BY 1;

SELECT count(*) AS missing_from_staging FROM core.dim_calendar c
WHERE extract(year FROM c.calendar_day) IN (
    SELECT substring(object_key FROM 'consultant([0-9]{4})[.]json$')::int
    FROM metadata.load_log WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
)
AND NOT EXISTS (SELECT FROM staging.calendar_days d WHERE d.calendar_day=c.calendar_day
                  AND d.load_id=ANY(string_to_array(:'ids',',')::bigint[]));

SELECT count(*) AS duplicate_successes FROM (
    SELECT artifact_id FROM metadata.load_log
    WHERE source_code='github_d10xa_consultant' AND status='success'
    GROUP BY artifact_id HAVING count(*)>1
) t;
SELECT count(*) AS staged,sum(hashtextextended(d::text,0)) AS fingerprint FROM staging.calendar_days d;
COMMIT;
