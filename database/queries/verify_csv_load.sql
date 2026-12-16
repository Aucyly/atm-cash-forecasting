\set ON_ERROR_STOP on
\pset pager off
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
-- Для сверки конкретных версий передайте -v train_id=... -v test_id=...
\if :{?train_id}
\else
SELECT coalesce(max(load_id),0) AS train_id FROM metadata.load_log
WHERE source_code='alfa_mipt_2023' AND object_key='train.csv' AND status='success' \gset
\endif
\if :{?test_id}
\else
SELECT coalesce(max(load_id),0) AS test_id FROM metadata.load_log
WHERE source_code='alfa_mipt_2023' AND object_key='test.csv' AND status='success' \gset
\endif

SELECT count(*) AS raw_objects, (SELECT count(*) FROM staging.withdrawals) AS staging_rows,
       (SELECT count(*) FROM metadata.load_log) AS attempts FROM raw.artifacts;

SELECT artifact_id, object_key, schema_version, octet_length(payload) AS bytes,
       sha256, sha256 = encode(sha256(payload),'hex') AS hash_ok
FROM raw.artifacts WHERE source_code='alfa_mipt_2023' ORDER BY artifact_id;

WITH counts AS (
    SELECT load_id, count(*) AS n FROM staging.withdrawals GROUP BY load_id
)
SELECT l.load_id, l.object_key, l.artifact_id, l.status, l.rows_read, l.rows_written,
       coalesce(c.n,0) AS actual, l.rows_written=coalesce(c.n,0)
       AND (l.status<>'success' OR l.rows_read=c.n) AS counters_ok,
       round(extract(epoch FROM l.finished_at-l.started_at),3) AS seconds
FROM metadata.load_log l LEFT JOIN counts c USING(load_id)
WHERE source_code='alfa_mipt_2023' ORDER BY load_id;

SELECT count(*)=2 AS valid_selection
FROM metadata.load_log l JOIN raw.artifacts a USING (artifact_id,source_code,object_key)
WHERE source_code='alfa_mipt_2023' AND status='success'
  AND ((load_id=:'train_id' AND object_key='train.csv')
    OR (load_id=:'test_id' AND object_key='test.csv')) \gset
\if :valid_selection
\else
  DO $$ BEGIN RAISE EXCEPTION 'Не найдена пара успешных загрузок train и test'; END $$;
\endif

SELECT coalesce(split,'TOTAL') AS split, count(*) AS rows, count(DISTINCT atm_id) AS atms,
       min(value_day) AS first_day, max(value_day) AS last_day,
       count(target) AS known, count(*) FILTER (WHERE target_missing) AS missing,
       count(*) FILTER (WHERE target IS NULL) AS nulls,
       count(*) FILTER (WHERE target=0) AS zeros, count(*) FILTER (WHERE target<0) AS negative,
       count(*) FILTER (WHERE NOT valid OR issues <> '[]'::jsonb) AS invalid
FROM staging.withdrawals WHERE load_id IN (:'train_id', :'test_id')
GROUP BY GROUPING SETS ((split),()) ORDER BY grouping(split),split DESC;

WITH keys AS (
    SELECT atm_id,value_day,count(*) AS n FROM staging.withdrawals
    WHERE load_id IN (:'train_id', :'test_id') GROUP BY atm_id,value_day
), shared AS (
    SELECT atm_id FROM staging.withdrawals WHERE load_id=:'train_id'
    INTERSECT
    SELECT atm_id FROM staging.withdrawals WHERE load_id=:'test_id'
)
SELECT count(*) FILTER (WHERE n>1) AS duplicate_keys,
       (SELECT count(*) FROM shared) AS shared_atms FROM keys;

-- Отпечаток типизированных строк для сравнения до и после повтора.
SELECT load_id, min(row_no), max(row_no), sum(hashtextextended(w::text,0)) AS fingerprint
FROM staging.withdrawals w WHERE load_id IN (:'train_id', :'test_id') GROUP BY load_id ORDER BY load_id;
COMMIT;
