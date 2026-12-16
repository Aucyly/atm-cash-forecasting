\set ON_ERROR_STOP on
\pset pager off
SELECT current_setting('server_version') AS version, current_database(), current_user,
       current_setting('server_encoding') AS encoding, current_setting('TimeZone') AS timezone;
WITH objects AS (
    SELECT n.nspname AS schema_name, c.relname, c.relkind, c.oid
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname IN ('raw','staging','core','metadata','mart') AND c.relkind IN ('r','v')
), counts AS (
    SELECT schema_name, relname, relkind,
        (SELECT count(*) FROM pg_constraint WHERE conrelid=o.oid AND contype='p') pk,
        (SELECT count(*) FROM pg_constraint WHERE conrelid=o.oid AND contype='f') fk,
        (SELECT count(*) FROM pg_constraint WHERE conrelid=o.oid AND contype='u') uq,
        (SELECT count(*) FROM pg_constraint WHERE conrelid=o.oid AND contype='c') checks,
        (SELECT count(*) FROM pg_index WHERE indrelid=o.oid AND indisvalid) indexes,
        (SELECT count(*) FROM pg_attribute WHERE attrelid=o.oid AND attnum>0 AND attnotnull) required
    FROM objects o
)
SELECT coalesce(schema_name,'TOTAL') AS schema, relname, relkind, sum(pk) pk, sum(fk) fk,
       sum(uq) uq, sum(checks) checks, sum(indexes) indexes, sum(required) required
FROM counts GROUP BY GROUPING SETS ((schema_name,relname,relkind),())
ORDER BY schema_name NULLS LAST, relname;
SELECT schemaname,tablename,indexname FROM pg_indexes
WHERE schemaname IN ('raw','staging','metadata','core') ORDER BY 1,2;
SELECT string_agg(format('SELECT %L AS object, count(*) AS rows FROM %I.%I',
       schemaname||'.'||tablename,schemaname,tablename),' UNION ALL ' ORDER BY schemaname,tablename)
FROM pg_tables WHERE schemaname IN ('raw','staging','metadata','core','mart') \gexec
DO $$
BEGIN
    IF (SELECT count(*) FROM pg_tables WHERE schemaname IN ('raw','staging','metadata','core','mart')) <> 17
       OR (SELECT count(*) FROM pg_views WHERE schemaname='mart') <> 3
       OR EXISTS (SELECT FROM pg_constraint WHERE connamespace IN
          ('raw'::regnamespace,'staging'::regnamespace,'metadata'::regnamespace,'core'::regnamespace)
          AND NOT convalidated) THEN
        RAISE EXCEPTION 'Проверьте состав объектов и валидность ограничений';
    END IF;
END $$;
