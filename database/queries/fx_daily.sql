-- Техническая шкала по датам действия. Не гарантирует доступность на момент прогноза.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
\ir fx_selection.sql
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
)
SELECT * FROM daily ORDER BY calendar_day,currency_code;
COMMIT;
