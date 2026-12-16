"""Локальное профилирование исходных CSV без изменения данных."""
from collections import Counter
import csv
from hashlib import sha256
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports" / "profiling"
KEY = ["atm_id", "value_day"]
P = [.01, .05, .25, .50, .75, .95, .99]


def save(table, name):
    table.to_csv(OUT / f"{name}.csv", index=False, encoding="utf-8-sig")
    return table


def markdown(table):
    def row(values):
        return "| " + " | ".join(str(x) for x in values) + " |"
    return "\n".join([row(table.columns), row(["---"] * len(table.columns)),
                      *map(row, table.itertuples(index=False, name=None))])


def read_sources():
    frames, files, missing, examples = {}, [], [], []
    for name in ("train", "test", "sample_submition"):
        path = ROOT / "data" / "input" / f"{name}.csv"
        raw = path.read_bytes()
        encoding = "ascii" if raw.isascii() else "utf-8-sig"
        header = raw.splitlines()[0].decode(encoding)
        sep = csv.Sniffer().sniff(header, delimiters=",;\t|").delimiter
        df = pd.read_csv(path, encoding=encoding, sep=sep)
        frames[name] = df
        files.append(dict(file=path.name, bytes=len(raw), encoding=encoding,
                          separator=sep, rows=len(df), columns=len(df.columns),
                          duplicates=df.duplicated().sum(), sha256=sha256(raw).hexdigest()))
        for col, series in df.items():
            missing.append(dict(file=name, column=col, dtype=str(series.dtype),
                                missing=series.isna().sum(), percent=100*series.isna().mean()))
        for title, part in [("Первые", df.head()), ("Последние", df.tail())]:
            examples.append(f"### {title} пять строк {path.name}\n\n" + markdown(part))
    return (frames, save(pd.DataFrame(files), "files"),
            save(pd.DataFrame(missing), "missing"), examples)


def profile(name, df):
    df = df.assign(value_day=pd.to_datetime(df.value_day, format="%Y-%m-%d"))
    if df[KEY].isna().any().any():
        raise ValueError(f"{name}: пропуск в ключе")
    keys = df.groupby(KEY).target
    sizes = keys.size()
    series = df.groupby("atm_id").agg(
        first=("value_day", "min"), last=("value_day", "max"),
        rows=("target", "size"), known=("target", "count"),
        dates=("value_day", "nunique"), zeros=("target", lambda s: s.eq(0).sum()))
    series["missing"] = series.rows - series.known
    series["days"] = (series["last"] - series["first"]).dt.days + 1
    series["gaps"] = series.days - series.dates
    series.insert(0, "source", name)
    summary = dict(source=name, atms=len(series), start=df.value_day.min().date(),
                   end=df.value_day.max().date(), dates=df.value_day.nunique(),
                   repeated_keys=(sizes > 1).sum(), extra_rows=df.duplicated(KEY).sum(),
                   conflicts=(keys.nunique() > 1).sum(), negative=df.target.lt(0).sum(),
                   zero=df.target.eq(0).sum(), missing=df.target.isna().sum(),
                   known=df.target.count(), gaps=series.gaps.sum(),
                   with_gaps=series.gaps.gt(0).sum(), max_gap_total=series.gaps.max())
    return df, series.reset_index(), summary


def periods(test, sample):
    rows, expected = [], []
    template = Counter(sample.atm_id)
    for atm, group in test.groupby("atm_id"):
        unknown = group.loc[group.target.isna(), "value_day"].sort_values()
        last = group.loc[group.target.notna(), "value_day"].max()
        start, end = unknown.min(), unknown.max()
        tail = bool(len(unknown) and (pd.isna(last) or last < start))
        consecutive = len(unknown) == 14 and unknown.diff().iloc[1:].eq(pd.Timedelta(days=1)).all()
        ids = [f"{atm}_{i}" for i in range(1, len(unknown)+1)]
        expected.extend(ids)
        rows.append(dict(atm_id=atm, last_known=last, start=start, end=end,
                         known=group.target.count(), unknown=len(unknown), tail=tail,
                         consecutive14=consecutive, next_day=start-last == pd.Timedelta(days=1),
                         matched=sum(template[k] == 1 for k in ids)))
    periods = save(pd.DataFrame(rows), "periods")
    keys = Counter(expected)
    check = dict(start_dates=periods.start.nunique(), tails=periods["tail"].sum(),
                 consecutive14=periods.consecutive14.sum(), next_day=periods.next_day.sum(),
                 first_start=periods.start.min().date(), last_start=periods.start.max().date(),
                 first_end=periods.end.min().date(), last_end=periods.end.max().date(),
                 matched=(keys & template).total(), absent=(keys-template).total(),
                 extra=(template-keys).total(), repeated_ids=sample.atm_id.duplicated().sum())
    return check


def plots(train, test, series):
    sns.set_theme(style="whitegrid", font="DejaVu Sans", context="paper", font_scale=1.25)
    colors = ["#245577", "#ac5424"]

    def finish(name, title, x, y):
        ax.set(title=title, xlabel=x, ylabel=y)
        ax.grid(axis="x", visible=False)
        sns.despine()
        fig.savefig(OUT / f"{name}.png", dpi=300, bbox_inches="tight")
        plt.close(fig)

    both = pd.concat([train, test])
    known = both.loc[both.target.notna()]
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.hist(known.target / 1e6, bins=100, color=colors[0], log=True)
    finish("volume", "Суточные объёмы снятия по всем известным наблюдениям",
           "Значение показателя, млн", "Число наблюдений (логарифмическая шкала)")

    fig, ax = plt.subplots(figsize=(9, 4))
    for label, name, color in zip(["Обучающая выборка", "Тестовая выборка"],
                                  ["train", "test"], colors):
        ax.hist(series.loc[series.source.eq(name), "rows"],
                bins=np.linspace(0, series.rows.max(), 31), label=label,
                color=color, histtype="step", linewidth=1.8)
    ax.legend()
    finish("observations", "Длина рядов по банкоматам", "Число строк", "Число банкоматов")

    atm = series[series.source.eq("train")].sort_values(
        ["known", "days", "atm_id"], ascending=[False, False, True]).atm_id.iloc[0]
    one = train.loc[train.atm_id.eq(atm)].sort_values("value_day")
    fig, ax = plt.subplots(figsize=(9, 4))
    for _, segment in one.groupby(one.value_day.diff().dt.days.ne(1).cumsum()):
        ax.plot(segment.value_day, segment.target / 1e6, color=colors[0], lw=.9, marker=".", ms=2)
    finish("history", "Суточный объём снятия у банкомата с длинной историей",
           "Дата", "Значение показателя, млн")

    fig, ax = plt.subplots(figsize=(9, 4))
    calendar = pd.date_range(both.value_day.min(), both.value_day.max())
    for frame, label, color in zip([both, known], ["Есть строка", "Есть значение"], colors):
        counts = frame.groupby("value_day").atm_id.nunique()
        ax.plot(calendar, [counts.get(day, 0) for day in calendar],
                label=label, color=color, lw=1.25)
    ax.legend()
    finish("coverage", "Охват банкоматов по календарным датам", "Дата", "Число банкоматов")
    return atm


def main():
    OUT.mkdir(exist_ok=True, parents=True)
    frames, files, missing, examples = read_sources()
    train, a, sa = profile("train", frames["train"])
    test, b, sb = profile("test", frames["test"])
    summary = save(pd.DataFrame([sa, sb]), "summary")
    series = save(pd.concat([a, b], ignore_index=True), "atm_series")
    stats = save(pd.DataFrame({name: df.target.describe(percentiles=P)
                               for name, df in [("train", train), ("test", test)]})
                 .rename_axis("metric").reset_index(), "target_stats")
    lengths = save(series.groupby("source", sort=False).rows.describe(percentiles=P)
                   .T.rename_axis("metric").reset_index(), "lengths")
    x, y = set(a.atm_id), set(b.atm_id)
    relation = dict(common=len(x & y), train_only=len(x-y), test_only=len(y-x),
                    shared_keys=len(pd.MultiIndex.from_frame(train[KEY]).intersection(
                        pd.MultiIndex.from_frame(test[KEY]))),
                    **periods(test, frames["sample_submition"]))
    checks = save(pd.DataFrame(list(relation.items()), columns=["metric", "value"]), "checks")
    spans = series.groupby("source", sort=False).days.describe().T.rename_axis("metric").reset_index()
    atm = plots(train, test, series)
    sections = [
        "# Профилирование исходных данных",
        "Повторный запуск из корня проекта в PowerShell — "
        "`& .\\.venv\\Scripts\\python.exe scripts/profile_source_data.py`. "
        "Контрольные суммы SHA-256 приведены в files.csv. "
        "Для файлов из символов ASCII совместима UTF-8. Исходную кодировку однозначно установить нельзя.",
        "## Основные результаты",
        f"Общих банкоматов в двух выборках — {len(x & y)}. В test известно {sb['known']} "
        f"значений, пропущено {sb['missing']}. У {relation['consecutive14']} из {len(y)} "
        f"устройств неизвестные значения занимают 14 последовательных дней. "
        f"Различных дат начала — {relation['start_dates']}. Совпадений с шаблоном — "
        f"{relation['matched']}. Для ретроспективной проверки нужно ограничивать историю "
        "датой начала прогноза каждого устройства, чтобы исключить использование будущих фактов.",
        "## Файлы", markdown(files.drop(columns="sha256")),
        "Строки подсчитаны без заголовка. Дубликаты — повторные вхождения сверх первого. "
        "Типы определены при чтении, даты для расчётов разобраны отдельно. Доли пропусков указаны в процентах.",
        markdown(missing.round(6)), "## Временные ряды",
        markdown(summary.set_index("source").T.rename_axis("metric").reset_index()),
        "repeated_keys — число повторяющихся пар банкомат–дата, extra_rows — лишние вхождения. "
        "conflicts — пары с разными известными значениями. В atm_series.csv для каждого устройства "
        "days — дни от первой до последней строки включительно, gaps — дни без строки внутри периода, "
        "missing — строки без значения, zeros — явные нули. Причины разрывов неизвестны.",
        "## Статистика известных значений target", markdown(stats.round(6)),
        "Стандартное отклонение выборочное. Единица измерения не подтверждена.",
        "## Распределение числа строк на банкомат", markdown(lengths.round(6)),
        "## Длительность индивидуального периода в днях", markdown(spans.round(6)),
        "## Связь выборок и проверка горизонта", markdown(checks),
        "В periods.csv даты отсортированы внутри банкомата. tails учитывает устройства, "
        "у которых все неизвестные значения идут после известных. consecutive14 проверяет "
        "14 последовательных дат, next_day — начало сразу после последнего факта. "
        "Для сверки к идентификатору добавлен номер неизвестного дня в порядке дат через подчёркивание. "
        "Сравнены ключи с учётом кратности. В шаблоне нет дат, yhat не используется как факт.",
        "## Графики", f"Для примера выбран банкомат `{atm}` с максимальным числом известных значений в train. "
        "Охват отражает наличие данных, работоспособность устройств не оценивалась.",
        *[f"![{title}]({key}.png)" for key, title in
          zip(["volume", "observations", "history", "coverage"],
              ["Объёмы", "Длина рядов", "Пример ряда", "Охват"])],
        "## Примеры в исходном порядке строк", *examples]
    (OUT / "report.md").write_text("\n\n".join(sections)+"\n", encoding="utf-8")
    print(summary.set_index("source").T.to_string())
    print(checks.to_string(index=False))


if __name__ == "__main__":
    main()
