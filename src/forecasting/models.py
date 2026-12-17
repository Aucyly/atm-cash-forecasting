"""Единый интерфейс прогноза по срезу. Модели возвращают также причины замещения."""
import numpy as np
import xgboost as xgb
from .features import CAL, FX, H, mean

PARAMS = dict(objective="reg:absoluteerror", eta=0.07, tree_method="hist",
              nthread=4, seed=42, subsample=1, colsample_bytree=1)
ROUNDS = 100
SETS = {"D": [], "E": CAL, "F": FX, "G": CAL+FX, "F3": FX}


def fit(x, y, variant, depth):
    columns = [k for k in x if k not in CAL+FX or k in SETS[variant]]
    scale = np.maximum(1, x.mean28.to_numpy())
    matrix = xgb.DMatrix(x[columns], label=y/scale, nthread=4)
    return xgb.train(dict(PARAMS, max_depth=depth), matrix, num_boost_round=ROUNDS)


def sarima(history):
    """SARIMA(0,0,0)×(1,0,0,7) с константой, условный МНК по полным парам."""
    x, y = history[:, :-7], history[:, 7:]
    pairs = np.isfinite(x) & np.isfinite(y)
    x, y = np.where(pairs, x, np.nan), np.where(pairs, y, np.nan)
    mx, my = mean(x), mean(y)
    a, b = x-mx[:, None], y-my[:, None]
    denom = np.nansum(a*a, axis=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        phi = np.nansum(a*b, axis=1)/denom
    intercept = my-phi*mx
    reason = np.full(len(x), "", dtype=object)
    reason[~np.isfinite(phi) | (abs(phi) >= 1)] = "unstable"
    reason[denom <= np.finfo(float).eps * np.nansum(x*x, axis=1)] = "singular"
    reason[pairs.sum(1) < 14] = "short"
    week = history[:, -7:]*phi[:, None]+intercept[:, None]
    result = np.column_stack([week, week*phi[:, None]+intercept[:, None]])
    result[reason != ""] = np.nan
    return result.ravel(), np.repeat(reason, H), phi, intercept


def predict(variant, frame, history, global_mean, booster=None):
    base = frame.weekday_mean.to_numpy(dtype=float)
    reasons = np.full(len(base), "", dtype=object)
    if variant == "A":
        pred = frame.weekly.to_numpy(dtype=float)
    elif variant == "B":
        pred = base
    elif variant == "C":
        pred, reasons, _, _ = sarima(history)
    else:
        pred = booster.inplace_predict(frame[booster.feature_names]) * np.maximum(1, frame.mean28.to_numpy())
        pred = np.where(frame.count28 > 0, pred, np.nan)
    bad = ~np.isfinite(pred)
    reasons[bad & (reasons == "")] = "missing_input_or_output"
    for fallback in (base, frame.mean28.to_numpy(), np.repeat(mean(history), H), global_mean):
        pred = np.where(np.isfinite(pred), pred, fallback)
    if not np.isfinite(pred).all():
        raise ValueError("Нет доступной истории для резерва")
    return np.maximum(0, pred), reasons


def metrics(y, pred):
    y, pred = np.asarray(y, float), np.asarray(pred, float)
    if y.shape != pred.shape or not np.isfinite(pred).all():
        raise ValueError("Неполный прогноз")
    keep = np.isfinite(y)
    err = np.abs(y[keep]-pred[keep])
    denom = abs(y[keep]).sum()
    return dict(n=int(keep.sum()), missing=int((~keep).sum()),
                MAE=float(err.mean()) if err.size else None,
                RMSE=float(np.sqrt((err**2).mean())) if err.size else None,
                WAPE=float(100*err.sum()/denom) if denom else None)
