"""Контроль сохранённых XML Банка России."""
import argparse
import csv
import json
import logging
import sys
from dataclasses import asdict
from pathlib import Path
from time import perf_counter

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))

from src.processing.fx_publisher import publish
from src.quality.fx_rules import read_policy
from src.quality.fx_validator import validate
from src.utils.config import ROOT,load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def save_reports(runs, output):
    directory = ROOT/"reports/fx_quality"
    directory.mkdir(parents=True,exist_ok=True)
    (directory/"quality_summary.txt").write_text(output,encoding="utf-8")
    with (directory/"quality_rules.csv").open("w",encoding="utf-8-sig",newline="") as stream:
        rows = [dict(**run.summaries["object"],quality_run_id=run.quality_run_id,**asdict(t))
                for run in runs for t in run.results]
        writer = csv.DictWriter(stream,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main(publication=False):
    parser = argparse.ArgumentParser(description="Публикация валют" if publication else __doc__)
    parser.add_argument("--load-ids",nargs="+",type=int)
    parser.add_argument("--dry-run",action="store_true")
    args = parser.parse_args()
    start = perf_counter()
    log = logging.getLogger("src.fx")
    try:
        settings = load_settings()
        configure_logging(settings)
        with engine_scope(settings) as engine:
            params = engine,settings.fx,read_policy(),args.load_ids
            if publication:
                results = publish(*params,dry_run=args.dry_run)
            else:
                runs = validate(*params,dry_run=args.dry_run)
                results = [dict(**run.summaries["object"],load_id=run.loads["fx"],**run.metadata(),
                                metrics={t.rule_code:t.metrics for t in run.results
                                         if t.rule_code in ("coverage","nominal","rate","unit")},
                                problems=[t.rule_code for t in run.results if t.status!="pass"])
                           for run in runs]
        output = json.dumps(dict(dry_run=args.dry_run,results=results,
                                 seconds=round(perf_counter()-start,4)),default=str,indent=2)
        print(output)
        log.info("Валюты %s, dry_run=%s, решения %s","публикация" if publication else "контроль",
                 args.dry_run,[(r["load_id"],r["quality_run_id"],r["decision"]) for r in results])
        if not args.dry_run and not publication:
            save_reports(runs,output)
        return int(any(r["decision"]=="blocked" for r in results))
    except Exception as exc:
        log.error("Валюты: %s", str(exc) if isinstance(exc,ValueError) else type(exc).__name__)
        return 1 if isinstance(exc,ValueError) else 2


if __name__ == "__main__":
    sys.exit(main())
