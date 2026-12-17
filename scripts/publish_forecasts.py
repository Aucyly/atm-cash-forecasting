"""Проверка артефактов и явная публикация в PostgreSQL."""
import argparse
import json
import sys
from pathlib import Path
from time import perf_counter
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd

from src.forecasting.features import ROOT, OUT, read_panel, load_settings, engine_scope
from src.forecasting.storage import artifacts, submission, publish, verify_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    start = perf_counter()
    meta = json.loads((OUT/"experiments/current.json").read_text())
    rows = artifacts(meta, ROOT/"models"/meta["uid"])
    verify_rows(rows)
    if read_panel(args.report).digest != meta["digest"]:
        raise ValueError("Изменились входы")
    template = pd.read_csv(ROOT/"data/input/sample_submition.csv", dtype={"atm_id": str})
    export = submission(rows, template)
    print("Проверено шагов", len(rows), "экспорт", len(export))
    if args.apply:
        with engine_scope(load_settings()) as engine:
            added = publish(engine, rows, meta)
        export.to_csv(OUT/"exports/submission.csv", index=False)
        print("Добавлено выпусков", added, "время", round(perf_counter()-start, 3))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        with (OUT/"testing/publish-errors.log").open("a") as log:
            print(type(exc).__name__, getattr(getattr(exc, "orig", None), "sqlstate", ""), file=log)
        sys.exit("Ошибка публикации — "+type(exc).__name__)
