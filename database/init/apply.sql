\set ON_ERROR_STOP on
BEGIN;
SELECT pg_advisory_xact_lock(16005432);
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname='atm_app') AS create_app \gset
\if :create_app
  \getenv pw APP_PASSWORD
  CREATE ROLE atm_app LOGIN PASSWORD :'pw';
  \unset pw
\endif
SELECT to_regclass('metadata.load_log') IS NULL AS initial \gset
\if :initial
  \i /pas/init/01_sources.sql
  \i /pas/init/02_core.sql
\endif
-- Новые транзакционные миграции со своей проверкой состояния добавляются здесь.
\i /pas/init/03_rules.sql
\i /pas/init/04_views.sql
\i /pas/init/05_comments.sql
GRANT USAGE ON SCHEMA raw, staging, core, metadata, mart TO atm_app;
GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, core, metadata, mart TO atm_app;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA raw, core, metadata TO atm_app;
GRANT INSERT ON ALL TABLES IN SCHEMA raw, staging, core, metadata TO atm_app;
GRANT UPDATE ON metadata.load_log, core.forecast_runs, core.forecasts TO atm_app;
COMMIT;
