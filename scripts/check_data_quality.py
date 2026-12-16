"""Проверка выбранной пары загрузок CSV."""
import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.quality.results import read_policy
from src.quality.validator import validate
from src.utils.config import ROOT, load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train-load-id", type=int)
    parser.add_argument("--test-load-id", type=int)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    log = logging.getLogger("src.quality")
    try:
        settings = load_settings()
        configure_logging(settings)
        policy = read_policy()
        with engine_scope(settings) as engine:
            run = validate(engine, settings.csv, policy, args.train_load_id,
                           args.test_load_id, dry_run=args.dry_run)
        print(run.summary())
        log.info("Контроль %s, пробный режим %s, решение %s", run.quality_run_id,
                 run.dry_run, run.metadata()["decision"])
        if not run.dry_run:
            run.write(ROOT / "reports" / "quality")
        return 1 if run.metadata()["decision"] == "blocked" else 0
    except Exception as exc:
        log.error("Техническая ошибка контроля (%s)", type(exc).__name__)
        print("Контроль не завершён. Проверьте конфигурацию, успешные load_id и доступ к БД.",
              file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
