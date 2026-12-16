\set ON_ERROR_STOP on
BEGIN;
-- Отрицательные тестовые ключи не расходуют значения identity.
SET LOCAL plpgsql.check_asserts = on;
DO $$
DECLARE
    day0 date := DATE '2077-01-01';
    cut timestamptz := '2077-01-01 00:00:00+03';
BEGIN
    INSERT INTO raw.artifacts(artifact_id,source_code,object_key,sha256,media_type,schema_version,payload)
    VALUES (-1,'demo','demo',encode(sha256('abc'::bytea),'hex'),'text/plain','1','abc');
    INSERT INTO metadata.load_log(load_id,source_code,object_key,status,artifact_id)
    VALUES (-1,'demo','demo','success',-1),(-2,'demo','test','success',NULL);
    INSERT INTO metadata.data_quality_log(check_id,load_id,rule_code,category,failed_count,status,action_taken,details)
    SELECT id, owner_id, code, 'types', failures, state, 'demo',
           jsonb_build_object('quality_run_id', txid_current()::text, 'rules_version','demo',
               'loads',jsonb_build_object('train',-1,'test',-2), 'scope',area, 'signature','demo',
               'total',3,'dry_run',false,'manifest',jsonb_build_array('train:r1','pair:r2','test:r1'),
               'status',state,'rule_code',code,'load_id',owner_id)
    FROM (VALUES (-1,-1,'r1','train',0,'pass'),(-2,-1,'r2','pair',1,'warn'),
                 (-3,-2,'r1','test',0,'pass')) x(id,owner_id,code,area,failures,state);
    INSERT INTO staging.withdrawals(load_id,row_no,valid,issues,target_missing)
    VALUES (-1,1,true,'[]',true);
    INSERT INTO core.dim_calendar(calendar_day) SELECT day0+i FROM generate_series(0,16) i
        ON CONFLICT DO NOTHING;
    INSERT INTO core.dim_atm VALUES ('000_demo',-1);
    INSERT INTO core.fact_withdrawals VALUES ('000_demo',day0,0,'train',-1),('000_demo',day0+2,100,'train',-1);
    RAISE NOTICE 'OK 01 valid rows and zero target';
    BEGIN
        INSERT INTO core.fact_withdrawals VALUES ('000_demo',day0,1,'train',-1);
        RAISE EXCEPTION 'duplicate accepted';
    EXCEPTION WHEN unique_violation THEN RAISE NOTICE 'OK 02 duplicate rejected'; END;
    BEGIN
        INSERT INTO core.fact_withdrawals VALUES ('000_demo',day0+1,-1,'test',-1);
        RAISE EXCEPTION 'negative accepted';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 03 negative rejected'; END;
    BEGIN
        INSERT INTO core.fact_withdrawals VALUES ('missing_demo',day0,10,'test',-1);
        RAISE EXCEPTION 'orphan accepted';
    EXCEPTION WHEN foreign_key_violation THEN RAISE NOTICE 'OK 04 unknown ATM rejected'; END;
    BEGIN
        INSERT INTO core.fact_withdrawals VALUES ('000_demo',day0+1,'NaN','test',-1);
        RAISE EXCEPTION 'NaN accepted';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 05 NaN rejected'; END;
    INSERT INTO core.forecast_periods VALUES (-1,'000_demo',day0,'validation'),(-2,'000_demo',day0+3,'blind');
    INSERT INTO core.model_versions VALUES (-1,'demo','1','{}','v1',NULL);
    BEGIN
        INSERT INTO core.forecast_runs(run_id,period_id,model_id,cutoff_at,input_hash,attempt_no,status)
        VALUES (-4,-1,-1,cut,'h',4,'published');
        RAISE EXCEPTION 'direct publication accepted';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 06 direct publication blocked'; END;
    INSERT INTO core.forecast_runs(run_id,period_id,model_id,cutoff_at,input_hash,attempt_no)
    SELECT -i,-1,-1,cut,'h',i FROM generate_series(1,3) i;
    INSERT INTO metadata.data_lineage(edge_id,upstream,downstream,transformation,code_version,load_id,run_id)
    VALUES (-1,'core.fact_withdrawals','core.forecasts','demo','v1',-1,-1);
    INSERT INTO core.forecasts SELECT -1,i,10 FROM generate_series(1,13) i;
    BEGIN
        UPDATE core.forecast_runs SET status='published' WHERE run_id=-1;
        RAISE EXCEPTION 'incomplete accepted';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 07 incomplete blocked'; END;
    INSERT INTO core.forecasts VALUES (-1,14,10);
    UPDATE core.forecast_runs SET status='published' WHERE run_id=-1;
    ASSERT (SELECT count(*) FROM mart.mart_forecasting WHERE run_id=-1 AND is_latest)=14;
    RAISE NOTICE 'OK 08 published 14 steps';
    INSERT INTO core.forecasts SELECT -2,i,15 FROM generate_series(1,14) i;
    BEGIN
        UPDATE core.forecast_runs SET status='published' WHERE run_id=-2;
        RAISE EXCEPTION 'repeat accepted';
    EXCEPTION WHEN unique_violation THEN RAISE NOTICE 'OK 09 duplicate publication blocked'; END;
    BEGIN
        UPDATE core.forecasts SET yhat=100 WHERE run_id=-1;
        RAISE EXCEPTION 'update accepted';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 10 immutable steps'; END;
    BEGIN
        UPDATE core.forecast_runs SET status='failed' WHERE run_id=-1;
        RAISE EXCEPTION 'status changed';
    EXCEPTION WHEN check_violation THEN RAISE NOTICE 'OK 11 immutable publication'; END;
    UPDATE core.forecast_runs SET status='failed',finished_at=clock_timestamp(),error_message='demo' WHERE run_id=-3;
    ASSERT (SELECT count(*) FROM mart.mart_forecasting WHERE run_id=-1 AND is_latest)=14;
    ASSERT NOT EXISTS (SELECT FROM mart.mart_forecasting WHERE run_id IN (-2,-3));
    ASSERT EXISTS (SELECT FROM mart.mart_forecasting WHERE run_id=-1 AND horizon_day=3
                   AND value_day=day0+2 AND absolute_error=90);
    RAISE NOTICE 'OK 12 mart_forecasting retains last success and errors';
    ASSERT (SELECT count(*) FROM mart.mart_features WHERE atm_id='000_demo')=17;
    ASSERT (SELECT count(*) FROM mart.mart_features WHERE atm_id='000_demo' AND is_gap)=1;
    ASSERT (SELECT count(*) FROM mart.mart_features WHERE atm_id='000_demo' AND is_blind)=14;
    RAISE NOTICE 'OK 13 mart_features overlaps, gaps and blind days';
    ASSERT EXISTS (SELECT FROM mart.mart_operations WHERE operation='forecast' AND operation_id=-3 AND status='failed');
    ASSERT (SELECT checks_total FROM mart.mart_operations WHERE operation='load' AND operation_id=-1)=2;
    ASSERT (SELECT quality_pair_status FROM mart.mart_operations WHERE operation='load' AND operation_id=-2)='warn';
    RAISE NOTICE 'OK 14 mart_operations failed run and aggregated checks';
    INSERT INTO core.forecast_runs(run_id,period_id,model_id,cutoff_at,input_hash,attempt_no)
    VALUES (-5,-1,-1,cut,'changed',1);
    INSERT INTO core.forecasts SELECT -5,i,0 FROM generate_series(1,14) i;
    UPDATE core.forecast_runs SET status='published', finished_at=clock_timestamp()+interval '1 second'
    WHERE run_id=-5;
    ASSERT (SELECT count(*) FROM mart.mart_forecasting WHERE run_id=-5 AND is_latest)=14;
    ASSERT (SELECT count(*) FROM mart.mart_forecasting WHERE run_id=-1 AND NOT is_latest)=14;
    RAISE NOTICE 'OK 15 history retained after new publication';
    BEGIN
        INSERT INTO raw.artifacts(artifact_id,source_code,object_key,sha256,media_type,schema_version,payload)
        VALUES (-2,'demo','demo',encode(sha256('abc'::bytea),'hex'),'text/plain','1','abc');
        RAISE EXCEPTION 'duplicate source accepted';
    EXCEPTION WHEN unique_violation THEN RAISE NOTICE 'OK 16 duplicate artifact blocked'; END;
    INSERT INTO raw.artifacts(artifact_id,source_code,object_key,sha256,media_type,schema_version,payload)
    VALUES (-2,'demo','demo',encode(sha256('def'::bytea),'hex'),'text/plain','1','def');
    RAISE NOTICE 'OK 17 changed source accepted';
END $$;
ROLLBACK;
