"""Получить производственный календарь по диапазону core или за указанный год."""
import argparse
import csv
import json
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.calendar_loader import CalendarError, load_year, years
from src.utils.config import ROOT, load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def save_reports(results, label):
    directory = ROOT / "reports" / "calendar"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{label}_load.txt").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    fields = ("year object_key url received_at http size sha256 etag last_modified "
              "load_id artifact_id holidays preholidays nowork marked ordinary overlaps "
              "overlap_dates duplicates extra_fields generated rows_read rows_written "
              "status seconds error").split()
    path = directory / "source_summary.csv"
    with path.open("a", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        if not stream.tell():
            writer.writeheader()
        for result in results:
            record = result.copy()
            for key in ("etag", "last_modified"):
                value = record.get(key, "")
                if value.lstrip().startswith(("=", "+", "-", "@")):
                    record[key] = "'"+value
            writer.writerow(record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--report", choices=["first", "repeated"])
    args = parser.parse_args()
    try:
        settings = load_settings()
        configure_logging(settings)
        with engine_scope(settings) as engine, requests.Session() as session:
            session.trust_env = False  # Не читать учётные данные из netrc.
            selected = [args.year] if args.year is not None else years(engine)
            results = []
            for year in selected:
                result = load_year(engine, settings.calendar, year, session, dry_run=args.dry_run)
                results.append(result)
                public = {k:v for k,v in result.items() if k not in ("etag","last_modified","url")}
                public["sha256"] = result.get("sha256", "")[:12]
                print(json.dumps(public, ensure_ascii=False))
        if args.report:
            save_reports(results, args.report)
        return int(any(r["status"] == "failed" for r in results))
    except Exception as exc:
        print(str(exc) if isinstance(exc, CalendarError) else type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
