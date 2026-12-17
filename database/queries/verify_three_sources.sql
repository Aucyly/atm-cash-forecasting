-- Сопоставление по датам действия без утверждения об известности сведений на cutoff_at.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL jit=off;
\ir fx_selection.sql
WITH versions AS (
    SELECT l.load_id,min(extract(year FROM f.calendar_day)) AS y,
           count(DISTINCT extract(year FROM f.calendar_day)) AS years
    FROM metadata.load_log l JOIN core.calendar_flags f USING(load_id)
    WHERE l.load_id=ANY(string_to_array(:'calendar_ids',',')::bigint[])
      AND l.status='success' AND l.source_code='github_d10xa_consultant' GROUP BY l.load_id
)
SELECT count(*)>0 AND count(*)=cardinality(string_to_array(:'calendar_ids',','))
       AND count(*)=count(DISTINCT y) AND bool_and(years=1) AS ok_calendar FROM versions \gset
\if :ok_calendar
\else
    DO $$ BEGIN RAISE EXCEPTION 'Choose one published calendar per year'; END $$;
\endif
WITH selected AS MATERIALIZED (
    SELECT * FROM core.fx_rates WHERE load_id=ANY(string_to_array(:'fx_ids',',')::bigint[])
), daily AS (
    SELECT d.calendar_day,c.currency_code,q.effective_day,q.nominal,q.rate_value,
           q.rate_value/q.nominal AS unit_rate,d.calendar_day-q.effective_day AS age_days,
           q.effective_day<d.calendar_day AS carried,q.load_id,q.published_at IS NULL AS unknown_publication
    FROM core.dim_calendar d CROSS JOIN (SELECT DISTINCT currency_code FROM selected) c
    LEFT JOIN LATERAL (
        SELECT * FROM selected r WHERE r.currency_code=c.currency_code AND r.effective_day<=d.calendar_day
        ORDER BY r.effective_day DESC LIMIT 1
    ) q ON true
), rates AS (
    SELECT calendar_day,max(effective_day) FILTER(WHERE currency_code='USD') AS usd_date,
           max(effective_day) FILTER(WHERE currency_code='EUR') AS eur_date,
           max(unit_rate) FILTER(WHERE currency_code='USD') AS usd,
           max(unit_rate) FILTER(WHERE currency_code='EUR') AS eur
    FROM daily GROUP BY calendar_day
), features AS MATERIALIZED (SELECT * FROM mart.mart_features),
joined AS MATERIALIZED (
    SELECT m.*,f.calendar_day,f.in_holidays,f.in_preholidays,f.in_nowork,
           r.usd_date,r.eur_date,r.usd,r.eur
    FROM features m LEFT JOIN core.calendar_flags f ON f.calendar_day=m.value_day
        AND f.load_id=ANY(string_to_array(:'calendar_ids',',')::bigint[])
    LEFT JOIN rates r ON r.calendar_day=m.value_day
)
SELECT (SELECT count(*) FROM features) AS original,count(*) AS positions,count(target) AS facts,
       count(*) FILTER(WHERE is_gap) AS gaps,count(*) FILTER(WHERE is_blind) AS blind,
       count(calendar_day) AS calendar_matches,count(usd) AS usd_matches,count(eur) AS eur_matches,
       count(*) FILTER(WHERE target=0) AS zeros,
       count(*) FILTER(WHERE usd_date>value_day OR eur_date>value_day) AS future,
       count(*)-count(DISTINCT (atm_id,value_day)) AS duplicates,
       (SELECT count(*) FROM (SELECT atm_id,value_day,target,is_gap,is_blind FROM features
                              EXCEPT ALL SELECT atm_id,value_day,target,is_gap,is_blind FROM joined) d)
         AS lost_or_changed,
       sum(target) IS NOT DISTINCT FROM (SELECT sum(target) FROM features) AS same_sum
FROM joined;
COMMIT;
