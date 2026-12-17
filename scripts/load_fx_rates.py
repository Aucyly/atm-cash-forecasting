"""Загрузка XML_dynamic Банка России по валюте и году."""
import argparse
import csv
import json
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.fx_loader import FxError, load_fx, years
from src.utils.config import ROOT, load_settings
from src.utils.database import engine_scope
from src.utils.logger import configure_logging


def save_reports(results, label):
    directory = ROOT/"reports/fx"
    directory.mkdir(parents=True, exist_ok=True)
    (directory/f"{label}_load.txt").write_text(
        json.dumps(results,default=str,ensure_ascii=False,indent=2),encoding="utf-8")
    fields = ("source currency year object_key url date_req1 date_req2 VAL_NM_RQ start end "
              "http received_at content_type size sha256 encoding root root_attributes "
              "record_attributes elements extras load_id artifact_id first last rows_read "
              "rows_written min_nominal max_nominal vunit_count unit_mismatches sample "
              "errors issue_counts status error seconds").split()
    with (directory/"source_summary.csv").open("a",encoding="utf-8-sig",newline="") as stream:
        writer = csv.DictWriter(stream,fieldnames=fields)
        if not stream.tell():
            writer.writeheader()
        for result in results:
            record = {}
            for k,v in result.items():
                if isinstance(v,(list,dict)):
                    v = json.dumps(v,default=str,ensure_ascii=False)
                if isinstance(v,str) and v.lstrip().startswith(("=","+","-","@")):
                    v = "'"+v
                record[k] = v
            writer.writerow(record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--currency",type=str.upper)
    parser.add_argument("--year",type=int)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run",action="store_true")
    mode.add_argument("--report",choices=["first","repeated"])
    args = parser.parse_args()
    try:
        settings = load_settings()
        configure_logging(settings)
        results = []
        with engine_scope(settings) as engine, requests.Session() as session:
            session.trust_env = False
            periods = [args.year] if args.year is not None else years(engine)
            for code in ([args.currency] if args.currency else settings.fx.currencies):
                for year in periods:
                    result = load_fx(engine,settings.fx,code,year,session,dry_run=args.dry_run)
                    results.append(result)
                    public = {k:v for k,v in result.items() if k not in
                              ("root_attributes","url","content_type","issue_counts")}
                    public["sha256"] = result.get("sha256","")[:12]
                    print(json.dumps(public,default=str,ensure_ascii=False))
        if args.report:
            save_reports(results,args.report)
        return int(any(r["status"]=="failed" for r in results))
    except Exception as exc:
        print(str(exc) if isinstance(exc,FxError) else type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
