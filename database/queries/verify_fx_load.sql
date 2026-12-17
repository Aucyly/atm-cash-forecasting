-- psql -v ids=9,10,11,12. Одна успешная версия на каждый выбранный объект.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT count(*) AS artifacts,count(*) FILTER(WHERE sha256=encode(sha256(payload),'hex')) AS hashes_ok
FROM raw.artifacts WHERE source_code='cbr_xml_dynamic';

SELECT l.object_key,l.load_id,l.status,l.artifact_id,l.rows_read,l.rows_written,
       octet_length(a.payload) AS bytes,left(a.sha256,12) AS sha_prefix,
       (SELECT count(*) FROM staging.fx_rates s WHERE s.load_id=l.load_id) AS staged
FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id,source_code,object_key)
WHERE l.source_code='cbr_xml_dynamic' ORDER BY l.load_id;

SELECT count(*)>0 AND count(*)=cardinality(string_to_array(:'ids',','))
       AND count(*)=count(DISTINCT object_key) AS valid_ids
FROM metadata.load_log WHERE source_code='cbr_xml_dynamic' AND status='success'
  AND load_id=ANY(string_to_array(:'ids',',')::bigint[]) \gset
\if :valid_ids
\else
    DO $$ BEGIN RAISE EXCEPTION 'Choose one successful load per FX object'; END $$;
\endif

SELECT load_id,currency_code,count(*) AS records,count(DISTINCT effective_day) AS days,
       min(effective_day),max(effective_day),min(nominal),max(nominal),
       min(rate_value/nullif(nominal,0)) AS min_unit,max(rate_value/nullif(nominal,0)) AS max_unit,
       count(*) FILTER(WHERE currency_code IS NULL OR effective_day IS NULL
                             OR nominal IS NULL OR rate_value IS NULL) AS missing,
       count(*) FILTER(WHERE NOT valid OR issues<>'[]'::jsonb) AS invalid,
       count(*) FILTER(WHERE nominal<=0 OR rate_value<=0) AS nonpositive,
       count(effective_day)-count(DISTINCT effective_day) AS duplicates,
       count(*) FILTER(WHERE d.calendar_day IS NULL) AS outside_calendar,
       count(published_at) AS known_publication
FROM staging.fx_rates s LEFT JOIN core.dim_calendar d ON d.calendar_day=s.effective_day
WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
GROUP BY 1,2 ORDER BY 1;

SELECT load_id,issue,count(*) FROM staging.fx_rates
CROSS JOIN LATERAL jsonb_array_elements_text(issues) issue
WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[]) GROUP BY 1,2 ORDER BY 1,2;

-- Независимый разбор проверенных ответов XML_dynamic средствами PostgreSQL.
WITH objects AS MATERIALIZED (
    SELECT l.load_id,l.rows_read,l.rows_written,split_part(l.object_key,'_',2) AS code,
           xmlparse(document convert_from(a.payload,
              CASE WHEN encode(substring(a.payload FROM 1 FOR 150),'escape') ~* '(windows-|cp)1251'
                   THEN 'WIN1251' ELSE 'UTF8' END)) AS doc
    FROM metadata.load_log l JOIN raw.artifacts a USING(artifact_id,source_code,object_key)
    WHERE l.load_id=ANY(string_to_array(:'ids',',')::bigint[])
), original AS MATERIALIZED (
    SELECT o.load_id,o.code,x.* FROM objects o CROSS JOIN LATERAL
    XMLTABLE('/ValCurs/Record' PASSING o.doc COLUMNS
        seq FOR ORDINALITY, day_text text PATH '@Date',
        val_id text PATH '@Id | @ID', root_id text PATH '../@ID | ../@Id',
        units text PATH 'Nominal', amount text PATH 'Value', unit_rate text PATH 'VunitRate') x
), stored AS (
    SELECT * FROM staging.fx_rates WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
), compared AS (
    SELECT coalesce(x.load_id,s.load_id) AS id, x.seq,s.row_no,
       (x.code IS DISTINCT FROM s.currency_code OR x.val_id IS DISTINCT FROM x.root_id
        OR x.val_id IS DISTINCT FROM CASE x.code WHEN 'USD' THEN 'R01235' WHEN 'EUR' THEN 'R01239' END
        OR x.day_text IS DISTINCT FROM to_char(s.effective_day,'DD.MM.YYYY')
        OR trim(x.units) IS DISTINCT FROM s.nominal::text
        OR CASE WHEN trim(x.amount) ~ '^[+-]?[0-9]+([,.][0-9]+)?$'
                THEN replace(x.amount,',','.')::numeric IS DISTINCT FROM s.rate_value ELSE true END
        OR s.published_at IS NOT NULL) AS changed,
       x.unit_rate IS NOT NULL AS has_unit,
       CASE WHEN trim(x.unit_rate) ~ '^[+-]?[0-9]+([,.][0-9]+)?$'
            THEN s.nominal IS NULL OR s.nominal <= 0 OR s.rate_value IS NULL
              OR replace(x.unit_rate,',','.')::numeric <= 0
              OR 2 * abs(replace(x.unit_rate,',','.')::numeric * s.nominal - s.rate_value)
                 > s.nominal * ('1e-' || scale(replace(x.unit_rate,',','.')::numeric))::numeric
            ELSE x.unit_rate IS NOT NULL END AS different_unit
    FROM original x FULL JOIN stored s ON s.load_id=x.load_id AND s.row_no=x.seq
)
SELECT o.load_id,count(seq) AS xml_records,count(row_no) AS staged,
       count(seq) FILTER(WHERE row_no IS NULL) AS lost,
       count(row_no) FILTER(WHERE seq IS NULL) AS extra,
       count(*) FILTER(WHERE changed) AS changed,
       count(*) FILTER(WHERE has_unit) AS vunit_count,
       count(*) FILTER(WHERE different_unit) AS vunit_mismatches,
       count(seq)=o.rows_read AND count(row_no)=o.rows_written AS counters_ok
FROM objects o LEFT JOIN compared c ON c.id=o.load_id
GROUP BY o.load_id,o.rows_read,o.rows_written ORDER BY 1;

-- Величина интервала не является признаком ошибки.
WITH gaps AS (
    SELECT load_id,effective_day-lag(effective_day) OVER
        (PARTITION BY load_id ORDER BY effective_day,row_no) AS days
    FROM staging.fx_rates WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
)
SELECT load_id,days,count(*) AS intervals FROM gaps WHERE days IS NOT NULL GROUP BY 1,2 ORDER BY 1,2;

SELECT load_id,currency_code,effective_day,nominal,rate_value FROM staging.fx_rates
WHERE load_id=ANY(string_to_array(:'ids',',')::bigint[])
  AND effective_day IN (DATE '2020-01-01',DATE '2020-01-10') ORDER BY 1,3;

SELECT count(*) AS duplicate_successes FROM (
    SELECT artifact_id FROM metadata.load_log WHERE source_code='cbr_xml_dynamic'
    AND status='success' GROUP BY artifact_id HAVING count(*)>1
) t;
SELECT count(*) AS total_staged,sum(hashtextextended(t::text,0)) AS fingerprint FROM staging.fx_rates t;
COMMIT;
