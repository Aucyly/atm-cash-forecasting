"""Независимая сверка исходного XML и одной версии staging.fx_rates."""
import hashlib
import re
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, localcontext
from itertools import pairwise
from xml.etree.ElementTree import ParseError

import yaml
from defusedxml.ElementTree import fromstring
from defusedxml.common import DefusedXmlException
from sqlalchemy import text

from src.ingestion.fx_loader import unit_matches
from src.quality.results import CATEGORIES, Result, digest
from src.utils.config import ROOT

CODES = set("""records currency_present day_present nominal_present rate_present xml_records size coverage key row_no copies rate_conflict nominal_conflict valid issues structure xml_day xml_nominal xml_value finite consistent currency root_id record_id source object_key schema period nominal rate bounds ordinal unit success artifact hash read written dimension match years received newer archive publication availability""".split())
WARN = {"availability","newer","years","coverage"}


def read_policy():
    policy = yaml.safe_load((ROOT/"config/fx_quality.yaml").read_text(encoding="utf-8"))
    rules = policy["rules"]
    if (not policy["version"] or len(rules) != len(CODES) or {r["code"] for r in rules} != CODES
            or {r["category"] for r in rules} != set(CATEGORIES)):
        raise ValueError("Неполный реестр контроля валют")
    for rule in rules:
        rule["scope"] = "fx"
        if rule["severity"] != ("warn" if rule["code"] in WARN else "fail"):
            raise ValueError("Неверная критичность правила")
    return policy


def signature(policy, source):
    return digest([policy,source.source_code,source.schema_version,source.url,source.currencies,
                   source.start_mm_dd,source.end_mm_dd])


def context(info):
    return dict(currency=info["currency"], year=info["year"], start=str(info["start"]),
                end=str(info["end"]), val_id=info["VAL_NM_RQ"])


def inputs(conn, load, info):
    link = conn.execute(text("""
        SELECT l.*,a.source_code AS origin,a.object_key AS filename,a.schema_version,
               a.sha256,a.payload,a.received_at,
               (SELECT count(*) FROM raw.artifacts b WHERE b.source_code=l.source_code
                  AND b.object_key=l.object_key AND (b.received_at,b.artifact_id)>(a.received_at,a.artifact_id)
                  AND NOT EXISTS (SELECT FROM metadata.load_log x
                                  WHERE x.artifact_id=b.artifact_id AND x.status='success')) AS newer
        FROM metadata.load_log l LEFT JOIN raw.artifacts a USING(artifact_id) WHERE l.load_id=:id
    """), {"id":load}).one()
    rows = conn.execute(text("""
        SELECT row_no,currency_code,effective_day,nominal,rate_value,published_at,valid,issues
        FROM staging.fx_rates WHERE load_id=:id ORDER BY row_no
    """), {"id":load}).all()
    dim = set(conn.scalars(text("""
        SELECT calendar_day FROM core.dim_calendar WHERE calendar_day BETWEEN :start AND :end
    """),info))
    actual = hashlib.sha256(link.payload or b"").hexdigest()
    snapshot = digest([context(info),link.load_id,link.source_code,link.object_key,link.status,
                       link.artifact_id,link.origin,link.filename,link.schema_version,link.received_at,
                       link.sha256,actual,link.rows_read,link.rows_written,
                       [tuple(row) for row in rows],sorted(dim)])
    return link, rows, dim, actual, snapshot


def decimal_value(raw):
    value = (raw or "").strip().replace(",",".")
    if re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?",value):
        return Decimal(value)
    return None


def xml_values(record):
    raw = record.get("Date","")
    try:
        day = datetime.strptime(raw,"%d.%m.%Y").date()
        if day.strftime("%d.%m.%Y") != raw:
            day = None
    except ValueError:
        day = None
    nominal = (record.findtext("Nominal") or "").strip()
    n = Decimal(nominal) if re.fullmatch(r"[+-]?[0-9]+",nominal) else None
    return day,n,decimal_value(record.findtext("Value"))


def unit_ok(record, nominal, value):
    if record.find("VunitRate") is None:
        return True
    unit = decimal_value(record.findtext("VunitRate"))
    return unit_matches(unit, nominal, value)


def extrema(values):
    return dict(minimum=min(values,default=None),maximum=max(values,default=None))


def measure(conn, source, policy, load, info, missing):
    link, rows, dim, actual, snapshot = inputs(conn,load,info)
    code, val_id = info["currency"],info["VAL_NM_RQ"]
    lo, hi = info["start"],info["end"]
    n = len(rows)
    values = {}

    def check(key, failed, checked=1, **metrics):
        values[key] = int(failed),checked,metrics

    try:
        root = fromstring(link.payload or b"",forbid_dtd=True,forbid_entities=True,forbid_external=True)
    except (ParseError,DefusedXmlException,ValueError,LookupError):
        root = None
    records = root.findall("Record") if root is not None else []
    attrs = root.attrib if root is not None else {}
    parsed = [xml_values(r) for r in records]
    days = sorted({r.effective_day for r in rows if r.effective_day is not None})
    dates = [d for d in days if lo <= d <= hi]
    gaps = Counter((b-a).days for a,b in pairwise(dates))
    months = set(range(lo.month,hi.month+1))-{d.month for d in dates}
    check("records",not rows)
    check("currency_present",sum(not (r.currency_code or "").strip() for r in rows),n)
    for key,attr in (("day","effective_day"),("nominal","nominal"),("rate","rate_value")):
        check(key+"_present",sum(getattr(r,attr) is None for r in rows),n)
    check("xml_records",not records)
    check("size",len(records)!=n,xml=len(records),staging=n)
    check("coverage",len(months),hi.month-lo.month+1,missing_months=sorted(months),
          unique_days=len(days),without_quote=(hi-lo).days+1-len(dates),
          max_interval=max(gaps,default=0),intervals=dict(gaps),**extrema(dates))

    groups = defaultdict(list)
    for r in rows:
        groups[(r.currency_code,r.effective_day)].append(r)
    check("key",n-len(groups),n)
    check("row_no",n-len({r.row_no for r in rows}),n)
    check("copies",n-len({tuple(r[1:6]) for r in rows}),n)
    for key,attr in (("rate","rate_value"),("nominal","nominal")):
        check(key+"_conflict",sum(len({getattr(r,attr) for r in group})>1
                                  for group in groups.values()),len(groups))

    check("valid",sum(not r.valid for r in rows),n)
    check("issues",sum(r.issues!=[] for r in rows),n)
    check("structure",root is None or root.tag!="ValCurs" or any(
        len(r.findall("Nominal"))!=1 or len(r.findall("Value"))!=1 or len(r.findall("VunitRate"))>1
        or any(len(e) for e in r if e.tag in ("Nominal","Value","VunitRate")) for r in records))
    for i,key in enumerate(("xml_day","xml_nominal","xml_value")):
        check(key,sum(item[i] is None for item in parsed),len(parsed))
    check("finite",sum(r.rate_value is not None and not r.rate_value.is_finite() for r in rows),n)
    check("consistent",sum(r.valid != (r.issues==[] and None not in r[1:5]) for r in rows),n)
    check("currency",sum(r.currency_code!=code or code not in ("USD","EUR") for r in rows),n)
    check("root_id",{attrs[k] for k in ("Id","ID") if k in attrs}!={val_id})
    check("record_id",sum({r.get(k) for k in ("Id","ID") if k in r.attrib}!={val_id}
                          for r in records),len(records))
    check("source",not (link.source_code==link.origin==source.source_code))
    check("object_key",not (link.object_key==link.filename==info["object_key"]))
    check("schema",link.schema_version!=source.schema_version)
    check("period",attrs.get("DateRange1")!=lo.strftime("%d.%m.%Y")
          or attrs.get("DateRange2")!=hi.strftime("%d.%m.%Y"))

    ns = [r.nominal for r in rows if r.nominal is not None]
    rates = [r.rate_value for r in rows if r.rate_value is not None and r.rate_value.is_finite()]
    check("nominal",sum(v<=0 for v in ns),len(ns),**extrema(ns))
    check("rate",sum(v<=0 for v in rates),len(rates),**extrema(rates))
    check("bounds",sum(not lo<=d<=hi for d in days),len(days))
    check("ordinal",sum(r.row_no!=i for i,r in enumerate(rows,1)),n)
    with localcontext() as ctx:
        ctx.prec = 50
        units = [v/k for _,k,v in parsed if k and k>0 and v is not None]
    check("unit",sum(not unit_ok(r,k,v) for r,(_,k,v) in zip(records,parsed)),
          sum(r.find("VunitRate") is not None for r in records),**extrema(units))

    check("success",link.status!="success")
    check("artifact",not link.artifact_id or not link.payload,artifact_id=link.artifact_id,snapshot=snapshot)
    check("hash",actual!=link.sha256)
    check("read",link.rows_read!=len(records))
    check("written",link.rows_written!=n)
    check("dimension",len(set(days)-dim),len(days))
    stage = {r.row_no:(r.effective_day,r.nominal,r.rate_value) for r in rows}
    original = dict(enumerate(parsed,1))
    keys = stage.keys()|original.keys()
    check("match",sum(stage.get(k)!=original.get(k) for k in keys),len(keys))
    check("years",len(missing),len(source.currencies)*conn.scalar(text(
        "SELECT count(DISTINCT extract(year FROM calendar_day)) FROM core.dim_calendar"
    )),missing=sorted(missing))
    check("received",link.received_at is None,received_at=link.received_at)
    check("newer",link.newer,max(1,link.newer))
    check("archive",not dim)
    check("publication",sum(r.published_at is not None for r in rows),n)
    check("availability",1,published_at=None)
    for rule in policy["rules"]:
        key, severity = rule["code"],rule["severity"]
        failed,checked,metrics = values[key]
        status = severity if failed else "pass"
        action = {"pass":"Проверено","warn":"Учесть ограничение","fail":"Блокировать публикацию"}
        yield Result(key,rule["category"],load,"fx",status,checked,failed,"объектов",
                     rule["title"],rule["title"],severity,action[status],metrics)
