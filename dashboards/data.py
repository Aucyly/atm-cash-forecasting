"""Только чтение. В интерфейсе используются порядковые номера устройств."""
import pandas as pd
from sqlalchemy import text
from src.utils.config import load_settings
from src.utils.database import engine_scope


def query(sql, **params):
    with engine_scope(load_settings()) as db, db.begin() as c:
        c.exec_driver_sql("SET TRANSACTION READ ONLY")
        return pd.read_sql(text(sql), c, params=params)


DEVICES = """WITH devices AS (SELECT row_number() OVER (ORDER BY atm_id) AS num,atm_id FROM core.dim_atm) """
HISTORY = DEVICES + """SELECT value_day AS day, target::float8 AS amount, is_gap FROM mart.mart_features
    JOIN devices USING(atm_id) WHERE num=:n AND (is_gap OR has_fact) ORDER BY day"""
PERIODS = DEVICES + """SELECT DISTINCT num,start_day,model_name,run_id FROM mart.mart_forecasting
    JOIN devices USING(atm_id) WHERE purpose=:purpose AND is_latest ORDER BY 1,2,3"""
STEPS = """SELECT value_day AS day,yhat::float8 AS prediction,target::float8 AS actual
           FROM mart.mart_forecasting WHERE run_id=:run ORDER BY value_day"""
SCORES = """SELECT model_name, count(*) AS observations,avg(absolute_error) AS mae,
            sqrt(avg(absolute_error^2)) AS rmse,100*sum(absolute_error)/nullif(sum(abs(target)),0) AS wape
            FROM mart.mart_forecasting WHERE purpose='validation' AND is_latest AND target IS NOT NULL
            AND (CAST(:period AS date) IS NULL OR start_day=CAST(:period AS date))
            GROUP BY model_name ORDER BY wape"""
OPERATIONS = """SELECT l.load_id,l.object_key,l.status,l.started_at,
            round(extract(epoch from l.finished_at-l.started_at),2) AS seconds,
            l.rows_written,a.schema_version,left(a.sha256,12) AS fingerprint,
            o.checks_total,o.checks_warned,o.checks_failed,o.quality_pair_status
            FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id)
            JOIN mart.mart_operations o ON o.operation='load' AND o.operation_id=l.load_id
            ORDER BY l.load_id DESC"""


def export(frame):
    return frame.to_csv(index=False).encode("utf-8-sig")
