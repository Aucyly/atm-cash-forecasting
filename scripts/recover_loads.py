"""Проверка незавершённых попыток загрузки."""
import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.metadata.recovery import recover
from src.utils.config import load_settings, recovery_age
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse обычно повторяет ошибочный аргумент, который может содержать секрет.
        self.print_usage(sys.stderr)
        self.exit(2, "Некорректные параметры восстановления. См. --help.\n")


def parse_args(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Только диагностика (по умолчанию)")
    mode.add_argument("--apply", action="store_true", help="Завершить подтверждённые попытки")
    parser.add_argument("--load-id", type=int, action="append")
    parser.add_argument("--min-age-seconds", type=int, action="append")
    args = parser.parse_args(argv)
    for name in ("load_id", "min_age_seconds"):
        values = getattr(args, name)
        if values:
            if len(values) != 1:
                parser.error(name)
            setattr(args, name, values[0])
    if args.load_id is not None and not 1 <= args.load_id < 2**63:
        parser.error("load_id")
    if args.min_age_seconds is not None:
        try:
            recovery_age(args.min_age_seconds)
        except ValueError:
            parser.error("min_age_seconds")
    return args


def main(argv=None):
    args = parse_args(argv)
    logger = logging.getLogger("src.recovery")
    try:
        settings = load_settings()
        configure_logging(settings)
        with engine_scope(settings) as engine:
            report = recover(engine, args.min_age_seconds or settings.recovery_min_age_seconds,
                             load_id=args.load_id, apply=args.apply)
        logger.info("Восстановление %s, running=%d, завершено=%d, неоднозначно=%d",
                    report["mode"], report["running"], report["recovered"], report["ambiguous"])
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return int(bool(report["ambiguous"] or (args.load_id and not report["inspected"])))
    except Exception as exc:
        logger.error("Восстановление прервано (%s)", type(exc).__name__)
        print(json.dumps({"error": "Проверьте конфигурацию, подключение и журнал попыток",
                          "mode": "apply" if args.apply else "dry-run"}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    sys.exit(main())
