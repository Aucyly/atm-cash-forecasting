"""Штатная загрузка локального архива CSV."""
import argparse
import sys
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.csv_loader import load_csv
from src.utils.config import load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split", choices=("train", "test"))
    selected = parser.parse_args().split
    start = perf_counter()
    failed = False
    try:
        settings = load_settings()
        configure_logging(settings)
        with engine_scope(settings) as engine:
            for split in ([selected] if selected else ("train", "test")):
                r = load_csv(engine, settings.csv, split)
                failed |= r.status == "failed"
                print(f"{r.filename} | {r.status} | load_id={r.load_id or '-'} "
                      f"| artifact_id={r.artifact_id or '-'} | {r.seconds:.3f} с")
                print(f"  SHA-256: {r.digest[:16] or '-'} | байт: {r.size if r.size is not None else '-'}")
                print(f"  Прочитано: {r.rows_read} | записано: {r.rows_written} "
                      f"| строк с ошибками типизации: {r.invalid}")
                if r.error:
                    print(f"  Ошибка: {r.error}")
    except Exception as exc:
        print(f"Ошибка запуска: {type(exc).__name__}", file=sys.stderr)
        failed = True
    print(f"Общее время: {perf_counter() - start:.3f} с")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
