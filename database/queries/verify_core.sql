-- Полная сверка всего ядра с одной выбранной парой исходного архива.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL jit=off;
SELECT count(*) AS atms,count(DISTINCT atm_id) AS unique_atms,
       count(*) FILTER(WHERE NOT EXISTS (
           SELECT FROM staging.withdrawals s WHERE s.load_id=a.first_load_id AND s.atm_id=a.atm_id
       )) AS bad_origin
FROM core.dim_atm a;

SELECT min(calendar_day),max(calendar_day),count(*) AS days,
       max(calendar_day)-min(calendar_day)+1-count(*) AS holes,
       count(*)-count(DISTINCT calendar_day) AS duplicates,
       bool_or(calendar_day=DATE '2020-02-29') AS leap_day,
       count(*) FILTER(WHERE iso_weekday<>extract(isodow FROM calendar_day)) AS bad_iso
FROM core.dim_calendar;

SELECT split,count(*) AS facts,count(*) FILTER(WHERE target=0) AS zeros,
       count(*) FILTER(WHERE target<0) AS negative,
       count(*) FILTER(WHERE a.atm_id IS NULL OR c.calendar_day IS NULL
                             OR l.status IS DISTINCT FROM 'success') AS broken_links
FROM core.fact_withdrawals f LEFT JOIN core.dim_atm a USING(atm_id)
LEFT JOIN core.dim_calendar c ON c.calendar_day=f.value_day
LEFT JOIN metadata.load_log l ON l.load_id=f.load_id
GROUP BY ROLLUP(split) ORDER BY split;

SELECT count(*) AS duplicate_keys FROM (
    SELECT atm_id,value_day FROM core.fact_withdrawals GROUP BY 1,2 HAVING count(*)>1
) d;

WITH src AS (
    SELECT * FROM staging.withdrawals WHERE load_id IN (:train_id,:test_id) AND target IS NOT NULL
)
SELECT count(*) FILTER(WHERE s.load_id=f.load_id AND s.target=f.target AND s.split=f.split) AS matched,
       count(*) FILTER(WHERE f.load_id IS NULL) AS lost,
       count(*) FILTER(WHERE s.load_id IS NULL) AS extra,
       count(*) FILTER(WHERE s.load_id IS NOT NULL AND f.load_id IS NOT NULL AND
          (s.load_id,s.target,s.split) IS DISTINCT FROM (f.load_id,f.target,f.split)) AS changed
FROM src s FULL JOIN core.fact_withdrawals f USING(atm_id,value_day);

WITH expected AS (
    SELECT atm_id,max(value_day)-13 AS start_day FROM staging.withdrawals
    WHERE load_id=:test_id GROUP BY atm_id
)
SELECT count(p.period_id) AS periods,count(DISTINCT p.atm_id) AS devices,
       count(DISTINCT p.start_day) AS starts,min(p.start_day),max(p.start_day),max(p.start_day+13) AS last_end,
       count(*) FILTER(WHERE e.atm_id IS NULL OR p.purpose IS DISTINCT FROM 'blind') AS mismatches
FROM expected e FULL JOIN core.forecast_periods p USING(atm_id,start_day);

SELECT count(*) AS positions,count(*) FILTER(WHERE c.calendar_day IS NULL OR s.row_no IS NULL
       OR s.target IS NOT NULL OR NOT s.target_missing OR f.target IS NOT NULL) AS bad_positions
FROM core.forecast_periods p CROSS JOIN generate_series(0,13) i
LEFT JOIN core.dim_calendar c ON c.calendar_day=p.start_day+i
LEFT JOIN staging.withdrawals s ON s.load_id=:test_id AND s.atm_id=p.atm_id AND s.value_day=p.start_day+i
LEFT JOIN core.fact_withdrawals f ON f.atm_id=p.atm_id AND f.value_day=p.start_day+i;

SELECT load_id,code_version,upstream,downstream,count(*) AS links
FROM metadata.data_lineage GROUP BY 1,2,3,4 ORDER BY 1,2,4;
SELECT count(*) AS edges,count(DISTINCT (load_id,upstream,downstream,code_version)) AS unique_edges
FROM metadata.data_lineage;

-- Независимая сетка от первой до последней исходной даты каждого устройства.
WITH src AS MATERIALIZED (
    SELECT atm_id,value_day,target,load_id FROM staging.withdrawals WHERE load_id IN (:train_id,:test_id)
), bounds AS (
    SELECT atm_id,min(value_day) AS lo,max(value_day) AS hi,bool_or(load_id=:test_id) AS test
    FROM src GROUP BY atm_id
), expected AS MATERIALIZED (
    SELECT b.atm_id,b.lo+i AS value_day,s.target,s.load_id IS NULL AS gap,
           b.test AND b.lo+i>=b.hi-13 AS blind
    FROM bounds b CROSS JOIN LATERAL generate_series(0,b.hi-b.lo) i
    LEFT JOIN src s ON s.atm_id=b.atm_id AND s.value_day=b.lo+i
), actual AS MATERIALIZED (
    SELECT *,count(*) OVER(PARTITION BY atm_id,value_day) AS copies FROM mart.mart_features
)
SELECT count(e.atm_id) AS expected,count(m.atm_id) AS positions,count(m.target) AS known,
       count(*) FILTER(WHERE m.is_gap) AS gaps,count(*) FILTER(WHERE m.is_blind) AS blind,
       count(*) FILTER(WHERE m.target=0) AS zeros,count(*) FILTER(WHERE m.copies>1) AS duplicated,
       count(*) FILTER(WHERE m.is_gap AND m.is_blind) AS overlap,
       count(*) FILTER(WHERE m.atm_id IS NULL OR e.atm_id IS NULL OR
         (e.target,e.target IS NOT NULL,e.gap,e.blind,extract(isodow FROM e.value_day))
         IS DISTINCT FROM (m.target,m.has_fact,m.is_gap,m.is_blind,m.iso_weekday)) AS mismatches
FROM expected e FULL JOIN actual m USING(atm_id,value_day);

-- Сравнить отпечатки полных строк (включая исходные ключи и время) между запусками.
SELECT 'dim_atm' AS relation,count(*),sum(hashtextextended(t::text,0)) AS fingerprint FROM core.dim_atm t
UNION ALL SELECT 'dim_calendar',count(*),sum(hashtextextended(t::text,0)) FROM core.dim_calendar t
UNION ALL SELECT 'fact_withdrawals',count(*),sum(hashtextextended(t::text,0)) FROM core.fact_withdrawals t
UNION ALL SELECT 'forecast_periods',count(*),sum(hashtextextended(t::text,0)) FROM core.forecast_periods t
UNION ALL SELECT 'data_lineage',count(*),sum(hashtextextended(t::text,0)) FROM metadata.data_lineage t;
COMMIT;
