-- Общая проверка версий внутри транзакции вызывающего сценария psql.
WITH versions AS (
    SELECT l.load_id, min(f.currency_code) AS code,min(extract(year FROM f.effective_day)) AS y,
           count(DISTINCT (f.currency_code,extract(year FROM f.effective_day))) AS objects
    FROM metadata.load_log l JOIN core.fx_rates f USING(load_id)
    WHERE l.load_id=ANY(string_to_array(:'fx_ids',',')::bigint[])
      AND l.status='success' AND l.source_code='cbr_xml_dynamic'
    GROUP BY l.load_id
)
SELECT count(*)>0 AND count(*)=cardinality(string_to_array(:'fx_ids',','))
       AND count(*)=count(DISTINCT (code,y)) AND bool_and(objects=1) AS ok_fx
FROM versions \gset
\if :ok_fx
\else
    DO $$ BEGIN RAISE EXCEPTION 'Choose one published FX version per currency and year'; END $$;
\endif
