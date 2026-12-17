"""Сводные таблицы и рисунки для отчёта. Индивидуальные ряды не экспортируются."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import xgboost as xgb
from sqlalchemy import text

from src.forecasting.features import read_panel, OUT, ROOT, load_settings, engine_scope
from src.forecasting.storage import artifacts, NAMES

T = OUT/"tables"
F = OUT/"figures"
NAVY, TEAL = "#173960", "#00877f"
plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": "#cbd7dc", "axes.titleweight": "bold",
                     "text.color": NAVY, "font.size": 11, "axes.titlepad": 15})


def figure(name, title, xlabel, ylabel, draw):
    fig, ax = plt.subplots(figsize=(10, 4.7), layout="constrained")
    ax.set_axisbelow(True)
    ax.grid(axis="y", alpha=.22)
    draw(ax)
    ax.set(title=title, xlabel=xlabel, ylabel=ylabel)
    if ax.get_legend_handles_labels()[0]:
        ax.legend(frameon=False)
    for ext in ("png", "svg"):
        fig.savefig(F/f"{name}.{ext}", dpi=300)
    plt.close(fig)


def build(report):
    for d in (T, F):
        d.mkdir(exist_ok=True, parents=True)
    p = read_panel(report)
    m = json.loads((OUT/"experiments/current.json").read_text())
    if p.digest != m["digest"]:
        raise ValueError("Снимок изменён")
    folder = ROOT/"models"/m["uid"]
    data = artifacts(m, folder)
    test = data[(data.variant == m["winner"]) & (data.purpose == "validation")].copy()
    test["err"] = test.pred-test.actual
    values = p.values
    series = values.stack()
    by_day = values.mean(axis=1)/1e6
    idx = series.index.get_level_values(0)
    week = series.groupby(idx.day_of_week).mean()/1e6
    month = series.groupby(idx.day).mean()/1e6
    queries = {
        "gaps": """SELECT gaps,count(*) AS devices FROM (SELECT atm_id,count(*) filter(where is_gap)
                   AS gaps FROM mart.mart_features GROUP BY atm_id) t GROUP BY gaps ORDER BY gaps""",
        "sources": """SELECT source_code,status,count(*) attempts,sum(rows_written) written
                      FROM metadata.load_log GROUP BY 1,2 ORDER BY 1,2""",
        "quality": """SELECT rule_code,status,count(*) checks FROM metadata.data_quality_log
                      GROUP BY 1,2 ORDER BY 1,2""",
        "current_quality": """SELECT quality_run_id, sum(checks_total) checks,sum(checks_warned) warnings,
                             sum(checks_failed) failures FROM mart.mart_operations
                             WHERE quality_run_id IS NOT NULL GROUP BY 1""",
        "lineage": """SELECT upstream,downstream,transformation,count(*) edges
                      FROM metadata.data_lineage GROUP BY 1,2,3 ORDER BY 1,2,3""",
        "passport": """SELECT count(distinct atm_id) atms,min(value_day) first_day,max(value_day) last_day,
                      count(target) facts,count(*) filter(where is_gap) gaps,count(*) filter(where is_blind) blind,
                      count(*) filter(where target=0) zeros FROM mart.mart_features""",
        "storage": """SELECT count(*) runs,sum(steps) steps,sum(evaluated) evaluated FROM
            (SELECT r.run_id,count(*) steps,max((e.n_obs IS NOT NULL)::int) evaluated FROM core.forecast_runs r
             JOIN core.forecasts USING(run_id) LEFT JOIN core.evaluation e USING(run_id) GROUP BY r.run_id) t"""
    }
    with engine_scope(load_settings()) as engine, engine.begin() as c:
        c.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        for key, query in queries.items():
            pd.read_sql(text(query), c).to_csv(T/f"{key}.csv", index=False)
    gaps = pd.read_csv(T/"gaps.csv")
    figure("01_demand","Среднее снятие за день на банкомат","Дата","млн единиц target",
           lambda a: a.plot(by_day.index, by_day, color=NAVY, lw=1))
    figure("02_distribution","Распределение наблюдавшихся сумм","млн единиц target","Число наблюдений",
           lambda a: a.hist(series/1e6, bins=70, color=TEAL))
    figure("03_week","Средняя сумма по дням недели","День недели","млн единиц target",
           lambda a: a.bar("Пн Вт Ср Чт Пт Сб Вс".split(), week, color=NAVY))
    figure("04_month","Средняя сумма по числам месяца","Число месяца","млн единиц target",
           lambda a: a.bar(month.index, month, color=TEAL))
    figure("05_gaps","Пропуски внутри истории устройств","Дней без факта","Число банкоматов",
           lambda a: a.hist(gaps.gaps, weights=gaps.devices, bins=25, color=NAVY))
    figure("06_fx","Официальные курсы по датам действия","Дата","Рублей за единицу",
           lambda a: [a.plot(p.rates.index, p.rates[k], label=k, color=color)
                      for k, color in zip(("USD","EUR"), (TEAL,NAVY))])
    scores = pd.read_csv(T/"metrics.csv").sort_values("WAPE")
    figure("07_models","Точность на общей временной проверке","WAPE, %","Метод",
           lambda a: a.barh(scores.variant.map(NAMES), scores.WAPE, color=TEAL))
    e = pd.read_csv(T/"effects.csv").iloc[:4]
    figure("08_effect","Изменение ошибки относительно базового XGBoost","Набор факторов","Δ WAPE, п. п.",
           lambda a: a.bar(["Календарь","Курсы","Вместе","Курсы T−3"], e.delta_WAPE,
                           color=[TEAL if v < 0 else NAVY for v in e.delta_WAPE]))
    figure("09_comparison","Средние по известным парам валидации","Шаг прогноза, дней","млн единиц target",
           lambda a: [a.plot(range(1,15),test.dropna(subset=["actual"]).groupby("step")[k].mean()/1e6,
                             label=n, marker="o", color=color) for k,n,color in
                      [("actual","Факт",NAVY),("pred","Прогноз",TEAL)]])
    figure("10_errors","Распределение ошибок XGBoost","Прогноз минус факт, млн единиц target","Наблюдения",
           lambda a: a.hist(test.err.dropna()/1e6, bins=60, color=NAVY))
    if m["winner"] in ("D","E","F","G"):
        tree = xgb.Booster()
        tree.load_model(folder/m["versions"][m["winner"]+str(m["depth"])]["file"])
        gains = pd.Series(tree.get_score(importance_type="gain")).nlargest(12).sort_values()
        gains.to_csv(T/"importance.csv")
        labels = {"weekly":"Последний такой день","weekday_mean":"Среднее дня недели",
                  "gap_tail":"Пропуски подряд","weekday":"День недели","day":"Число месяца",
                  "weekday_count":"Число одноимённых дней","horizon":"Горизонт",
                  "month":"Месяц","weekend":"Выходной"}
        figure("11_gain","Вклад признаков в разбиения XGBoost","Средний выигрыш","",
               lambda a: a.barh([labels.get(k,k.replace("lag","Лаг ").replace("mean","Среднее ")
                                             .replace("count","Наблюдений ")) for k in gains.index],
                                gains, color=TEAL))
    # Агрегирование по группам исключает восстановление индивидуального ряда из рисунка.
    full = test.dropna(subset=["actual"]).copy()
    groups = full.groupby(["atm_id","start"])
    scores = groups.err.apply(lambda s: s.abs().sum())/groups.actual.sum().replace(0,np.nan)
    cuts = pd.qcut(scores.rank(method="first"), 3, labels=["Удачные","Типичные","Сложные"])
    full = full.join(cuts.rename("case"), on=["atm_id","start"])
    means = full.groupby(["case","step"], observed=True)[["actual","pred"]].mean()/1e6
    means.to_csv(T/"examples.csv")
    for i, (k, g) in enumerate(means.groupby(level=0, observed=True),12):
        figure(f"{i}_case",f"{k} прогнозы · среднее по трети периодов","Шаг, дней","млн единиц target",
               lambda a: [a.plot(range(1,15),g[col],color=color,label=label) for col,color,label in
                          [("actual",NAVY,"Факт"),("pred",TEAL,"Прогноз")]])
    times = []
    for path in sorted((ROOT/"reports/pipeline").glob("*/report.json"),key=lambda x:x.stat().st_mtime):
        r = json.loads(path.read_text("utf8"))
        times.append(dict(mode=r["mode"], source=r["sources"], status=r["status"], duration=r["seconds"],
                          **{k:v["seconds"] for k,v in r["stages"].items()}, **r["totals"]))
    pd.DataFrame(times).to_csv(T/"pipeline.csv", index=False)
    with pd.ExcelWriter(T/"results.xlsx", engine="openpyxl") as writer:
        for path in sorted(T.glob("*.csv")):
            pd.read_csv(path).to_excel(writer, sheet_name=path.stem, index=False)
    print("Рисунков", len(list(F.glob("*.png"))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", required=True)
    build(parser.parse_args().report)
