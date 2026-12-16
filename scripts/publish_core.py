"""Публикация проверенных наблюдений в core."""
import argparse
import json
import logging
import sys
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.processing.core_publisher import Blocked, publish
from src.quality.results import read_policy
from src.utils.config import load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train-load-id", type=int)
    parser.add_argument("--test-load-id", type=int)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    started = perf_counter()
    log = logging.getLogger("src.processing")
    try:
        settings = load_settings()
        configure_logging(settings)
        with engine_scope(settings) as engine:
            report = publish(engine, settings.csv, read_policy(), args.train_load_id,
                             args.test_load_id, dry_run=args.dry_run)
        report["result"] = "dry-run" if args.dry_run else "success"
        code = 0
    except Blocked as exc:
        report = dict(result="blocked", reason=str(exc))
        code = 1
    except Exception as exc:
        report = dict(result="error", reason=type(exc).__name__)
        code = 2
    report["seconds"] = round(perf_counter()-started, 3)
    log.log(logging.ERROR if code else logging.INFO, "Публикация core %s", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
