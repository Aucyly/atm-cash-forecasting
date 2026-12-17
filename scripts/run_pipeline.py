"""Подготовка банковских и внешних данных. По умолчанию только чтение без HTTP."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration.pipeline import run_pipeline, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Проверить и показать план без записи в БД")
    mode.add_argument("--apply", action="store_true", help="Разрешить запись результатов")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--offline", action="store_true", help="Использовать сохранённые версии без HTTP")
    source.add_argument("--refresh", action="store_true", help="Запросить JSON и XML из внешних источников")
    args = parser.parse_args(argv)
    try:
        report = run_pipeline(apply=args.apply, refresh=args.refresh)
        print(summary(report))
        return {"failed": 2, "blocked": 1}.get(report["status"], 0)
    except OSError:
        print("Ошибка доступа к локальному отчёту", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
