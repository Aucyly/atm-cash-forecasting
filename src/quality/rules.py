"""Запросы возвращают агрегаты по загрузке или по банкомату."""
from sqlalchemy import text

PROFILE = text("""
WITH src AS (
    SELECT *, issues ? 'invalid_atm_id' AS id_err,
           issues ? 'invalid_value_day' AS day_err, issues ? 'invalid_target' AS num_err,
           target > '-Infinity' AND target < 'Infinity' AS finite
    FROM staging.withdrawals WHERE load_id=:id
)
SELECT count(*) AS rows, count(DISTINCT atm_id) AS atms, count(target) AS known,
       count(*) FILTER (WHERE target IS NULL) AS nulls,
       count(*) FILTER (WHERE atm_id IS NULL) AS atm_null,
       count(*) FILTER (WHERE atm_id ~ '^[[:space:]]*$') AS atm_blank,
       count(*) FILTER (WHERE value_day IS NULL) AS day_null,
       count(*) - count(DISTINCT row_no) AS dup_no,
       count(*) FILTER (WHERE NOT valid) AS invalid,
       count(*) FILTER (WHERE day_err) AS bad_day,
       count(*) FILTER (WHERE num_err) AS bad_target,
       count(*) FILTER (WHERE id_err) AS bad_id,
       count(*) FILTER (WHERE NOT (
          valid = (issues='[]'::jsonb)
          AND CASE WHEN jsonb_typeof(issues)='array'
              THEN jsonb_array_length(issues) = id_err::int + day_err::int + num_err::int
              ELSE false END
          AND id_err = (atm_id IS NULL) AND day_err = (value_day IS NULL)
          AND target_missing IS NOT NULL AND NOT (target_missing AND num_err)
          AND (target IS NULL) = (target_missing OR num_err)
       )) AS inconsistent,
       count(*) FILTER (WHERE split IS NULL OR split <> ALL(:allowed)) AS split_invalid,
       count(*) FILTER (WHERE split IS DISTINCT FROM :split) AS split_mismatch,
       count(*) FILTER (WHERE atm_id ~ '[[:space:]]') AS spaces,
       count(*) FILTER (WHERE atm_id !~ :pattern) AS format,
       count(*) FILTER (WHERE finite AND target<0) AS negative,
       count(*) FILTER (WHERE NOT finite) AS special,
       count(*) FILTER (WHERE target=0) AS zeros,
       min(target) FILTER (WHERE finite) AS minimum, max(target) FILTER (WHERE finite) AS maximum,
       count(*) FILTER (WHERE value_day NOT BETWEEN :lo AND :hi) AS outside,
       min(value_day) FILTER (WHERE isfinite(value_day)) AS first_day,
       max(value_day) FILTER (WHERE isfinite(value_day)) AS last_day
FROM src
""")

DUPLICATES = text("""
WITH observations AS (
    SELECT atm_id,value_day,target,split,target_missing,valid,issues,count(*) AS n
    FROM staging.withdrawals WHERE load_id=:id
    GROUP BY atm_id,value_day,target,split,target_missing,valid,issues
), keys AS (
    SELECT atm_id,value_day,sum(n) AS n,
           count(*) FILTER (WHERE n>1) AS copies,
           sum(n-1) AS redundant,
           count(DISTINCT target) + bool_or(target IS NULL)::int AS variants
    FROM observations GROUP BY atm_id,value_day
)
SELECT count(*) FILTER (WHERE n>1) AS dup_key, coalesce(sum(n-1),0)::bigint AS extra,
       coalesce(sum(copies),0)::bigint AS dup_full, coalesce(sum(redundant),0)::bigint AS full_extra,
       count(*) FILTER (WHERE variants>1) AS conflict,
       count(*) AS key_groups, coalesce(sum(n-redundant),0)::bigint AS full_groups
FROM keys
""")

CALENDAR = text("""
WITH daily AS (
    SELECT atm_id, value_day AS day, count(target) AS known,
           count(*) FILTER (WHERE target IS NULL) AS missing,
           count(*) FILTER (WHERE target_missing AND target IS NULL) AS blanks
    FROM staging.withdrawals WHERE load_id=:id AND atm_id IS NOT NULL AND isfinite(value_day)
    GROUP BY atm_id,value_day
), seq AS (
    SELECT *, day-lag(day) OVER (PARTITION BY atm_id ORDER BY day)-1 AS gap,
           max(day) OVER (PARTITION BY atm_id)-(:horizon-1) AS start_day
    FROM daily
)
SELECT atm_id, min(day) AS first_day, max(day) AS end_day, start_day,
       count(*) AS days, coalesce(sum(gap),0) AS gaps, coalesce(max(gap),0) AS longest,
       coalesce(sum(known+missing) FILTER (WHERE day<start_day),0)::bigint AS history_rows,
       coalesce(sum(known+missing) FILTER (WHERE day>=start_day),0)::bigint AS horizon_rows,
       count(*) FILTER (WHERE gap>0) AS intervals,
       count(*) FILTER (WHERE day>=start_day) AS horizon_days,
       coalesce(sum(known) FILTER (WHERE day>=start_day),0)::bigint AS known_in_horizon,
       coalesce(sum(blanks) FILTER (WHERE day>=start_day),0)::bigint AS expected_blanks,
       coalesce(sum(missing) FILTER (WHERE day<start_day),0)::bigint AS unexpected,
       count(*) FILTER (WHERE day<start_day AND known>0) AS history_days,
       count(*) FILTER (WHERE day>=start_day-:window AND day<start_day AND known>0) AS window_days,
       coalesce(sum(known) FILTER (WHERE day>=start_day-:window AND day<start_day),0)::bigint AS window_rows
FROM seq GROUP BY atm_id,start_day ORDER BY atm_id
""")

LINKS = text("""
SELECT l.load_id, l.status, l.artifact_id, l.rows_read, l.rows_written,
       a.received_at, a.artifact_id IS NOT NULL AS artifact_ok,
       (a.source_code=l.source_code AND a.object_key=l.object_key
          AND l.source_code=:source AND l.object_key=:key) IS TRUE AS identity_ok,
       (a.sha256=encode(sha256(a.payload),'hex')) IS TRUE AS hash_ok,
       EXISTS (SELECT FROM metadata.load_log s WHERE s.artifact_id=a.artifact_id
               AND s.source_code=:source AND s.object_key=:key AND s.status='success') AS successful,
       pending.total AS later_versions, pending.unprocessed AS newer
FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id)
CROSS JOIN LATERAL (
    SELECT count(*) AS total, count(*) FILTER (WHERE NOT EXISTS (
        SELECT FROM metadata.load_log s WHERE s.artifact_id=b.artifact_id
        AND s.source_code=b.source_code AND s.object_key=b.object_key AND s.status='success'
    )) AS unprocessed
    FROM raw.artifacts b WHERE b.source_code=:source AND b.object_key=:key
    AND (b.received_at,b.artifact_id)>(a.received_at,a.artifact_id)
) pending
WHERE l.load_id=:id
""")

OVERLAP = text("""
SELECT count(*) FROM (
    SELECT atm_id FROM staging.withdrawals WHERE load_id=:train AND atm_id IS NOT NULL
    INTERSECT
    SELECT atm_id FROM staging.withdrawals WHERE load_id=:test AND atm_id IS NOT NULL
) shared
""")
