-- В дополнение к verify_fx_load.sql с теми же версиями.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
\ir fx_selection.sql
SELECT operation_id,checks_total,checks_warned,checks_failed,quality_pair_status,quality_run_id
FROM mart.mart_operations WHERE operation='load' ORDER BY 1;
SELECT load_id,currency_code,count(*) AS quotes,count(DISTINCT effective_day) AS days,
       min(effective_day),max(effective_day),min(nominal),max(nominal),count(published_at) AS known,
       min(rate_value/nominal) AS min_unit,max(rate_value/nominal) AS max_unit
FROM core.fx_rates WHERE load_id=ANY(string_to_array(:'fx_ids',',')::bigint[])
GROUP BY 1,2 ORDER BY 1;

WITH s AS (SELECT * FROM staging.fx_rates WHERE load_id=ANY(string_to_array(:'fx_ids',',')::bigint[])),
     f AS (SELECT * FROM core.fx_rates WHERE load_id=ANY(string_to_array(:'fx_ids',',')::bigint[]))
SELECT count(*) AS compared,count(*) FILTER(WHERE f.load_id IS NULL) AS lost,
       count(*) FILTER(WHERE s.load_id IS NULL) AS extra,
       count(*) FILTER(WHERE (s.nominal,s.rate_value,s.published_at) IS DISTINCT FROM
                             (f.nominal,f.rate_value,f.published_at)) AS changed
FROM s FULL JOIN f USING(load_id,currency_code,effective_day);

SELECT load_id,count(*) AS edges,count(DISTINCT (upstream,downstream)) AS unique_edges,
       sum(hashtextextended(t::text,0)) AS fingerprint
FROM metadata.data_lineage t WHERE load_id=ANY(string_to_array(:'fx_ids',',')::bigint[])
GROUP BY 1 ORDER BY 1;
SELECT count(*),sum(hashtextextended(t::text,0)) AS fingerprint FROM core.fx_rates t;
COMMIT;
