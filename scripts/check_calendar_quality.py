"""Контроль производственных календарей из сохранённых JSON."""
import argparse
import csv
import json
import logging
import sys
from dataclasses import asdict
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.processing.calendar_publisher import Blocked, publish
from src.quality.calendar_rules import read_policy
from src.quality.calendar_validator import validate
from src.utils.config import ROOT, load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def main(publication=False):
    parser = argparse.ArgumentParser(description="Публикация календарей" if publication else __doc__)
    parser.add_argument("--load-ids", nargs="+", type=int)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    start = perf_counter()
    log = logging.getLogger("src.calendar")
    try:
        settings = load_settings()
        configure_logging(settings)
        policy = read_policy()
        with engine_scope(settings) as engine:
            params = (engine, settings.calendar, policy, args.load_ids)
            if publication:
                reports = publish(*params, dry_run=args.dry_run)
            else:
                runs = validate(*params, dry_run=args.dry_run)
                reports = [dict(year=y, load_id=r.loads["calendar"], **r.metadata(),
                                saved=0 if args.dry_run else len(r.results),
                                metrics=next(t.metrics for t in r.results if t.rule_code=="marked"))
                           for y,r in runs]
        output = json.dumps(dict(dry_run=args.dry_run, results=reports,
                                 seconds=round(perf_counter()-start, 4)), ensure_ascii=False, indent=2)
        print(output)
        log.info("Календари %s, %s", "публикация" if publication else "контроль", output)
        if not args.dry_run and not publication:
            directory = ROOT / "reports/calendar_quality"
            directory.mkdir(parents=True, exist_ok=True)
            (directory/"quality_summary.txt").write_text(output, encoding="utf-8")
            with (directory/"quality_rules.csv").open("w", encoding="utf-8-sig", newline="") as stream:
                rows = [dict(year=y, quality_run_id=r.quality_run_id, **asdict(t))
                        for y,r in runs for t in r.results]
                writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        return int(any(r["decision"]=="blocked" for r in reports))
    except Exception as exc:
        reason = str(exc) if isinstance(exc, Blocked) or type(exc) is ValueError else type(exc).__name__
        log.error("Календари: %s", reason)
        return 1 if isinstance(exc, Blocked) else 2


if __name__ == "__main__":
    sys.exit(main())
