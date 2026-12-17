"""Дневные срезы для прямого прогноза. Граница исключает сам первый день."""
import json
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.utils.config import ROOT, load_settings
from src.utils.database import engine_scope

H = 14
OUT = ROOT / "reports/final"
CAL = ["in_holidays", "in_preholidays", "in_nowork"]
FX = ["USD", "EUR"]


@dataclass
class Panel:
    values: pd.DataFrame
    flags: pd.DataFrame
    rates: pd.DataFrame
    blind: pd.Series
    loads: dict
    digest: str


def read_panel(report):
    plan = json.loads(Path(report).read_text("utf8"))
    if plan["status"] not in ("success", "success_with_warnings"):
        raise ValueError("Нет успешной проверки источников")
    versions = plan["versions"]
    loads = {k: [r["load_id"] for r in v] for k, v in versions.items()}
    with engine_scope(load_settings()) as engine, engine.begin() as c:
        c.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        def read(sql):
            return pd.read_sql(text(sql), c, params=loads)

        data = read("SELECT atm_id, value_day, target::float8 AS target FROM mart.mart_features")
        flags = read("SELECT calendar_day,in_holidays,in_preholidays,in_nowork "
                     "FROM core.calendar_flags WHERE load_id=ANY(:calendar)")
        fx = read("SELECT effective_day,currency_code,rate_value::float8/nominal AS rate "
                  "FROM core.fx_rates WHERE load_id=ANY(:fx)")
        periods = read("SELECT atm_id,start_day FROM core.forecast_periods WHERE purpose='blind'")
        if c.scalar(text("SELECT count(*) FROM core.fact_withdrawals WHERE load_id<>ALL(:ids)"),
                    {"ids": loads["bank"]}):
            raise ValueError("В ядре обнаружены другие версии фактов")
    values = data.pivot(index="value_day", columns="atm_id", values="target")
    flags = flags.set_index("calendar_day", verify_integrity=True).sort_index()
    rates = fx.pivot(index="effective_day", columns="currency_code", values="rate")
    blind = pd.to_datetime(periods.set_index("atm_id", verify_integrity=True).start_day).sort_index()
    for frame in (values, flags, rates):
        frame.index = pd.to_datetime(frame.index)
    values = values.asfreq("D").sort_index(axis=1)
    if flags.index.difference(values.index).size or not values.index.isin(flags.index).all():
        raise ValueError("Неполный календарь")
    rates = rates.reindex(values.index).ffill()
    for day, group in blind.groupby(blind):
        if values.loc[day:, group.index].notna().any().any():
            raise ValueError("Факты пересекают слепой период")
    digest = sha256(json.dumps(loads, sort_keys=True).encode())
    for frame in (values, flags, rates, blind):
        digest.update(pd.util.hash_pandas_object(frame).values.tobytes())
    digest.update("|".join(values.columns).encode())
    return Panel(values, flags, rates, blind, loads, digest.hexdigest())


def history(values, start, ids, days):
    dates = pd.date_range(end=pd.Timestamp(start)-pd.Timedelta(days=1), periods=days)
    return values.reindex(index=dates, columns=ids).to_numpy(dtype=float).T


def mean(x):
    count = np.isfinite(x).sum(axis=1)
    return np.divide(np.nansum(x, axis=1), count, out=np.full(len(x), np.nan), where=count > 0)


def features(panel, start, ids, delay=1):
    if delay < 1:
        raise ValueError("Недопустимый срез курса")
    start = pd.Timestamp(start)
    days = pd.date_range(start, periods=H)
    x = history(panel.values, start, ids, 28)
    available = np.isfinite(x)
    cols = {"horizon": np.arange(1, H+1), "weekday": days.day_of_week,
            "month": days.month, "day": days.day, "weekend": days.day_of_week >= 5}
    cols.update(panel.flags.loc[days, CAL].to_dict("list"))
    data = {k: np.tile(v, len(ids)) for k, v in cols.items()}
    for n in (1, 7, 14, 28):
        data[f"lag{n}"] = np.repeat(x[:, -n], H)
        if n > 1:
            data[f"mean{n}"] = np.repeat(mean(x[:, -n:]), H)
            data[f"count{n}"] = np.repeat(available[:, -n:].sum(1), H)
    data["gap_tail"] = np.repeat(np.cumprod(~available[:, ::-1], axis=1).sum(1), H)
    same = x.reshape(len(ids), 4, 7).transpose(0, 2, 1).reshape(-1, 4)
    for name, a in (("weekday_mean", mean(same)), ("weekday_count", np.isfinite(same).sum(1)),
                    ("weekly", same[:, -1])):
        data[name] = np.tile(a.reshape(-1, 7), (1, 2)).ravel()
    rates = panel.rates.reindex([start-pd.Timedelta(days=delay)]).iloc[0]
    for code in FX:
        data[code] = rates[code]
    return pd.DataFrame(data, dtype="float32")


def training(panel, end, ids, delay=1):
    """Только завершённые блоки по 14 дней. Даты в хронологическом порядке."""
    end = pd.Timestamp(end)
    frames, targets = [], []
    for day in pd.date_range(panel.values.index[0]+pd.Timedelta(days=28),
                             end-pd.Timedelta(days=H), freq=f"{H}D"):
        x = features(panel, day, ids, delay)
        y = panel.values.loc[pd.date_range(day, periods=H), ids].to_numpy().T.ravel()
        mask = np.isfinite(y) & (x.count28.to_numpy() > 0)
        frames.append(x.loc[mask])
        targets.append(y[mask])
    return pd.concat(frames, ignore_index=True), np.concatenate(targets)
