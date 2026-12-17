"""Сравнение с фиксированным обучением до первого среза и отдельным выбором."""
import json
from hashlib import sha256
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd
import xgboost as xgb

from .features import H, ROOT, OUT, features, history, training
from .models import PARAMS, ROUNDS, SETS, fit, metrics, predict

TUNE = "2021-08-01"
SELECT = ["2021-09-01", "2021-09-20"]
TEST = ["2021-10-10", "2021-11-06", "2021-12-13"]
VARIANTS = ["A", "B", "C", *SETS]
TABLES = OUT / "tables"


def checksum(path):
    return sha256(path.read_bytes()).hexdigest()


def summary(df):
    return dict(**metrics(df.actual, df.pred), atms=df.atm_id.nunique(), forecasts=len(df),
                fallback=int(df.reason.ne("").sum()), affected=df.loc[df.reason.ne(""), "atm_id"].nunique(),
                native_pct=100*df.reason.eq("").mean(), coverage_pct=100*df.pred.notna().mean(),
                seconds=df.elapsed.sum())


def compare(data, groups):
    return pd.DataFrame([dict(zip(groups, key if isinstance(key, tuple) else (key,)), **summary(part))
                         for key, part in data.groupby(groups)])


def effects(data):
    rows = []
    for period, group in [("Все", data), *data.groupby("start")]:
        base = group[group.variant == "D"].set_index(["atm_id", "step", "start"])
        old = metrics(base.actual, base.pred)
        for v in ("E", "F", "G", "F3"):
            other = group[group.variant == v].set_index(base.index.names).loc[base.index]
            new = metrics(base.actual, other.pred)
            def errors(pred):
                return (base.actual-pred).abs().groupby(level=0).sum(min_count=1)
            a, b = errors(base.pred), errors(other.pred)
            row = dict(period=period, variant=v, better=int((b < a).sum()), eligible=a.count())
            for key in ("MAE", "RMSE", "WAPE"):
                row["delta_"+key] = new[key]-old[key]
                row["relative_"+key] = 100*(new[key]/old[key]-1) if old[key] else None
            rows.append(row)
    return pd.DataFrame(rows)


def run(panel):
    began = perf_counter()
    if panel.blind.min() < pd.Timestamp(SELECT[-1])+pd.Timedelta(days=H):
        raise ValueError("Подбор пересекает слепую проверку")
    ids = panel.values.columns.difference(panel.blind.index)
    code = [checksum(Path(__file__).with_name(k+".py")) for k in ("features", "models", "experiment")]
    uid = sha256(str((panel.digest, code, xgb.__version__)).encode()).hexdigest()[:20]
    folder = ROOT / "models" / uid
    folder.mkdir(exist_ok=True, parents=True)
    TABLES.mkdir(parents=True, exist_ok=True)
    x, y = training(panel, TUNE, ids)
    fx3, y3 = training(panel, TUNE, ids, delay=3)
    np.testing.assert_array_equal(y, y3)
    fitted, training_log = {}, {}

    def model(v, depth):
        tag = v+str(depth)
        path = folder / (tag+".ubj")
        meta = path.with_suffix(".json")
        if tag not in fitted:
            if meta.exists():
                info = json.loads(meta.read_text())
                if checksum(path) != info["sha256"]:
                    raise ValueError("Изменён артефакт модели")
                tree = xgb.Booster(params={"nthread": 4})
                tree.load_model(path)
            else:
                start = perf_counter()
                tree = fit(fx3 if v == "F3" else x, y, v, depth)
                tree.save_model(path)
                info = dict(seconds=perf_counter()-start, sha256=checksum(path),
                            depth=depth, rows=len(y), file=path.name)
                meta.write_text(json.dumps(info))
            fitted[tag], training_log[tag] = tree, info
        return fitted[tag]

    def forecast(day, devices, v, depth):
        tree = model(v, depth) if v in SETS else None
        start = perf_counter()
        frame = features(panel, day, devices, 3 if v == "F3" else 1)
        hist = history(panel.values, day, devices, 180)
        pred, reasons = predict(v, frame, hist, y.mean(), tree)
        duration = perf_counter()-start
        target = panel.values.loc[pd.date_range(day, periods=H), devices].to_numpy().T.ravel()
        return pd.DataFrame(dict(start=str(day)[:10], atm_id=np.repeat(devices, H),
                                 step=np.tile(np.arange(1, H+1), len(devices)),
                                 variant=v, actual=target, pred=pred, reason=reasons,
                                 elapsed=duration/len(pred)))

    tune = pd.DataFrame([dict(depth=d, **summary(forecast(TUNE, ids, "D", d))) for d in (4, 7)])
    tune.to_csv(TABLES/"tuning.csv", index=False)
    depth = int(tune.loc[tune.WAPE.idxmin(), "depth"])
    def evaluate(dates):
        return pd.concat([forecast(day, ids, v, depth) for day in dates for v in VARIANTS],
                         ignore_index=True)
    selection = evaluate(SELECT)
    sel = compare(selection, ["variant", "start"])
    sel.to_csv(TABLES/"selection.csv", index=False)
    # Минимум худшего WAPE на двух ранних срезах, затем доля замен и время.
    candidates = sel[sel.variant.isin(list("ABCD")) & (sel.coverage_pct == 100)]
    rank = candidates.groupby("variant").agg({"WAPE":"max", "fallback":"sum", "seconds":"sum"})
    winner = rank.sort_values(["WAPE", "fallback", "seconds"]).index[0]
    print("depth", depth, "selected", winner, flush=True)
    blind = pd.concat([forecast(day, group.index, winner, depth)
                       for day, group in panel.blind.groupby(panel.blind)], ignore_index=True)
    if blind.actual.notna().any() or blind.duplicated(["atm_id","step"]).any():
        raise ValueError("Некорректный слепой период")
    test = evaluate(TEST)
    for name, table in {"metrics": compare(test, ["variant"]),
                        "periods": compare(test, ["variant", "start"]),
                        "effects": effects(test),
                        "fallback": test.groupby(["variant", "reason"]).size().reset_index(name="rows")}.items():
        table.to_csv(TABLES/(name+".csv"), index=False)
    full = pd.concat([test.assign(purpose="validation"), blind.assign(purpose="blind")])
    path = folder/"results.parquet"
    full.to_parquet(path, index=False)
    meta = dict(uid=uid, digest=panel.digest, loads=panel.loads, code=code, train_before=TUNE,
                params=PARAMS, rounds=ROUNDS, depth=depth, xgboost=xgb.__version__, winner=winner,
                versions=training_log, result_hash=checksum(path), blind_rows=len(blind),
                blind_fallback=int(blind.reason.ne("").sum()), seconds=perf_counter()-began)
    (folder/"manifest.json").write_text(json.dumps(meta, indent=2))
    (OUT/"experiments/current.json").write_text(json.dumps(meta, indent=2))
    print(compare(test, ["variant"]).round(3).to_string(index=False), flush=True)
    print("seconds", meta["seconds"], "blind", len(blind), meta["blind_fallback"])
    return meta
