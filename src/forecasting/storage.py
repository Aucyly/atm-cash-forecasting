"""Пакетная транзакционная публикация и выгрузка по шаблону соревнования."""
import json
from hashlib import sha256

import numpy as np
import pandas as pd
from sqlalchemy import text

from .features import H, ROOT, OUT
from .experiment import checksum
from .models import SETS

NAMES = dict(A="Seasonal Naive", B="Weekday Mean", C="SARIMA", D="XGBoost",
             E="XGBoost Calendar", F="XGBoost FX", G="XGBoost Calendar FX", F3="XGBoost FX-3")


def verify_rows(rows):
    if not set(rows.purpose) <= {"blind", "validation"} or rows.empty:
        raise ValueError("Неизвестный период")
    if (not np.isfinite(rows.pred).all() or rows.pred.lt(0).any()
            or rows.loc[rows.purpose == "blind", "actual"].notna().any()):
        raise ValueError("Недопустимый прогноз или фиктивный факт")
    keys = ["purpose", "variant", "atm_id", "start"]
    if (rows.duplicated(keys+["step"]).any() or not rows.step.isin(range(1, H+1)).all()
            or not rows.groupby(keys, dropna=False).size().eq(H).all()):
        raise ValueError("Нарушена полнота горизонта")


def submission(rows, template):
    blind = rows[rows.purpose == "blind"]
    verify_rows(blind)
    pred = pd.Series(blind.pred.to_numpy(), index=blind.atm_id+"_"+blind.step.astype(str))
    if (list(template.columns) != ["atm_id", "yhat"] or not template.atm_id.is_unique
            or not pred.index.is_unique or set(pred.index) != set(template.atm_id)):
        raise ValueError("Неверные ключи шаблона")
    return template.assign(yhat=template.atm_id.map(pred))


def artifacts(meta, folder):
    for item in meta["versions"].values():
        if checksum(folder/item["file"]) != item["sha256"]:
            raise ValueError("Нарушена целостность модели")
    path = folder/"results.parquet"
    if checksum(path) != meta["result_hash"]:
        raise ValueError("Изменены результаты расчёта")
    return pd.read_parquet(path)


def register(c, v, meta):
    if v in SETS:
        info = meta["versions"][v+str(meta["depth"])]
        digest = info["sha256"]
        params = dict(meta["params"], depth=meta["depth"], rounds=meta["rounds"],
                      features=SETS[v], xgboost=meta["xgboost"], file=info["file"])
    else:
        params = dict(method=NAMES[v], weeks=4, seasonal_period=7, history_days=180)
        digest = meta["code"][1]
    params.update(train_before=meta["train_before"], winner=meta["winner"] == v,
                  snapshot=meta["digest"], loads=meta["loads"])
    bind = dict(name=NAMES[v], uid=meta["uid"], hash=digest, par=json.dumps(params),
                code=meta["code"][-1])
    c.execute(text("""INSERT INTO core.model_versions(model_name,version,parameters,code_version,artifact_hash)
        VALUES(:name,:uid,CAST(:par AS jsonb),:code,:hash) ON CONFLICT DO NOTHING"""), bind)
    return c.execute(text("""SELECT model_id FROM core.model_versions WHERE model_name=:name
        AND version=:uid AND artifact_hash=:hash AND parameters=CAST(:par AS jsonb)"""), bind).scalar_one()


def publish(engine, rows, meta):
    verify_rows(rows)
    added = 0
    with engine.begin() as c:
        if not c.scalar(text("SELECT pg_try_advisory_xact_lock(5262171,2)")):
            raise RuntimeError("Публикация уже идёт")
        c.exec_driver_sql("SET LOCAL jit=off")
        c.exec_driver_sql("SET LOCAL timezone='Europe/Moscow'")
        blind = set(c.execute(text("SELECT atm_id,start_day::text FROM core.forecast_periods WHERE purpose='blind'")))
        b = rows[rows.purpose == "blind"]
        if set(zip(b.atm_id, b.start)) != blind or set(b.variant) != {meta["winner"]}:
            raise ValueError("Слепые периоды не совпадают")
        for v, group in rows.groupby("variant"):
            model = register(c, v, meta)
            # Один элемент на выпуск, шаги идут строго в порядке горизонта.
            group = group.sort_values(["purpose", "atm_id", "start", "step"])
            payload = []
            for key, block in group.groupby(["atm_id", "start", "purpose"], sort=False):
                h = sha256(str((meta["digest"], v, *key)).encode()).hexdigest()
                payload.append(dict(a=key[0], d=key[1], kind=key[2], hash=h,
                                    predictions=block.pred.tolist()))
            params = dict(batch=json.dumps(payload, allow_nan=False), model=model)
            source = """jsonb_to_recordset(CAST(:batch AS jsonb))
                        AS s(a text,d date,kind text,hash text,predictions numeric[])"""
            c.execute(text(f"""INSERT INTO core.forecast_periods(atm_id,start_day,purpose)
                SELECT a,d,kind FROM {source} WHERE kind='validation' ON CONFLICT DO NOTHING"""), params)
            runs = c.execute(text(f"""
                INSERT INTO core.forecast_runs(period_id,model_id,cutoff_at,input_hash,attempt_no)
                SELECT period_id,:model,s.d::timestamptz,s.hash,coalesce(t.last_no,0)+1
                FROM {source} JOIN core.forecast_periods p ON (p.atm_id,p.start_day,p.purpose)=(s.a,s.d,s.kind)
                LEFT JOIN LATERAL (SELECT max(attempt_no) last_no,bool_or(status<>'failed') busy
                    FROM core.forecast_runs r WHERE r.period_id=p.period_id AND r.model_id=:model
                    AND r.input_hash=s.hash) t ON true WHERE t.busy IS NOT TRUE
                RETURNING run_id
            """), params).scalars().all()
            if runs:
                params["runs"] = runs
                c.execute(text(f"""INSERT INTO core.forecasts
                    SELECT r.run_id,i,s.predictions[i] FROM {source}
                    JOIN core.forecast_runs r ON r.input_hash=s.hash AND r.run_id=ANY(:runs)
                    CROSS JOIN generate_series(1,14) i"""), params)
                c.execute(text("""INSERT INTO core.evaluation(run_id,n_obs,mae,rmse,wape_pct)
                    SELECT r.run_id,count(*),avg(abs(f.target-s.yhat)),sqrt(avg((f.target-s.yhat)^2)),
                           100*sum(abs(f.target-s.yhat))/nullif(sum(abs(f.target)),0)
                    FROM core.forecast_runs r JOIN core.forecast_periods p USING(period_id)
                    JOIN core.forecasts s USING(run_id) JOIN core.fact_withdrawals f
                    ON f.atm_id=p.atm_id AND f.value_day=p.start_day+(s.horizon_day-1)
                    WHERE r.run_id=ANY(:runs) AND purpose='validation' GROUP BY r.run_id"""), params)
                for k, table in (("bank", "core.fact_withdrawals"), ("calendar", "core.calendar_flags"),
                                 ("fx", "core.fx_rates")):
                    if k == "calendar" and v not in ("E", "G") or k == "fx" and v not in ("F", "F3", "G"):
                        continue
                    c.execute(text("""INSERT INTO metadata.data_lineage
                        (upstream,downstream,transformation,code_version,load_id,run_id)
                        SELECT :src,'core.forecasts.yhat',:v,:uid,l,r
                        FROM unnest(CAST(:loads AS bigint[])) l CROSS JOIN unnest(CAST(:runs AS bigint[])) r
                        JOIN core.forecast_runs fr ON fr.run_id=r
                        JOIN core.forecast_periods fp USING(period_id)
                        WHERE :src <> 'core.fact_withdrawals' OR fp.purpose='blind'
                        OR l IN (SELECT DISTINCT load_id FROM core.fact_withdrawals WHERE split='train')"""),
                              dict(src=table, v=NAMES[v], uid=meta["uid"], runs=runs, loads=meta["loads"][k]))
                c.execute(text("UPDATE core.forecast_runs SET status='published' WHERE run_id=ANY(:runs)"), params)
                added += len(runs)
            checked = c.scalar(text(f"""SELECT count(*) FROM {source}
                JOIN core.forecast_runs r ON r.input_hash=s.hash AND r.model_id=:model AND r.status='published'
                JOIN core.forecasts f ON f.run_id=r.run_id AND f.yhat=s.predictions[f.horizon_day]"""), params)
            if checked != len(group):
                raise ValueError("Расхождение при сверке опубликованных шагов")
    return added
