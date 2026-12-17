"""Выбор полного контроля и запуск штатных валидаторов для новых версий."""
import json
from collections import Counter

from sqlalchemy import text

from src.metadata import quality_log
from src.processing import calendar_publisher, core_publisher, fx_publisher
from src.quality import calendar_rules, calendar_validator, fx_rules, fx_validator, results, validator
from src.quality.bank_snapshot import snapshot
from src.ingestion.fx_loader import request_info
from .session import Blocked

RULES = {"bank": results, "calendar": calendar_rules, "fx": fx_rules}
PUBLISHERS = {"bank": core_publisher, "calendar": calendar_publisher, "fx": fx_publisher}


def check_previous(conn, kind, source, obj):
    """При смене пары или правил прежний снимок нельзя молча заменить."""
    load = obj["load_id"]
    row = conn.execute(text("""
        SELECT details->'metrics'->'snapshot' AS proof FROM metadata.data_quality_log
        WHERE load_id=:id AND rule_code IN ('artifact_ok','artifact')
        ORDER BY check_id DESC LIMIT 1
    """), dict(id=load)).first()
    if not row:
        if conn.scalar(text("SELECT EXISTS(SELECT FROM metadata.data_quality_log WHERE load_id=:id)"),
                       dict(id=load)):
            raise Blocked("История контроля неполна")
        return
    if kind == "bank":
        actual = snapshot(conn, load)
    elif kind == "calendar":
        actual = calendar_rules.snapshot(*calendar_rules.inputs(conn, load, obj["year"]))
    else:
        info = request_info(source, obj["code"], obj["year"])
        actual = fx_rules.inputs(conn, load, info)[-1]
    if actual != row.proof:
        raise Blocked("Нет совпадающего отпечатка предыдущей версии. Требуется разбор")


def current(db, kind, source, policy, objects, loads):
    with db.begin() as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        signature = (results.fingerprint(policy, source) if kind == "bank"
                     else RULES[kind].signature(policy, source))
        previous = conn.scalar(text("""
            SELECT details->>'signature' FROM metadata.data_quality_log
            WHERE details->'loads'=CAST(:loads AS jsonb) ORDER BY check_id DESC LIMIT 1
        """), dict(loads=json.dumps(loads)))
        if previous == signature:
            latest = quality_log.read_complete(conn, loads, policy, signature)
            if not latest:
                raise Blocked("Последний контроль неполон или повреждён")
            return latest
        for obj in objects:
            check_previous(conn, kind, source, obj)


def control(db, kind, source, policy, objects, apply, report):
    loads = {o.get("split", kind): o["load_id"] for o in objects}
    latest = current(db, kind, source, policy, objects, loads)
    if latest:
        rid, checks = latest
    else:
        if kind == "bank":
            run = validator.validate(db, source, policy, loads["train"], loads["test"], dry_run=not apply)
        elif kind == "calendar":
            run = calendar_validator.validate(db, source, policy, [loads[kind]], dry_run=not apply)[0][1]
        else:
            run = fx_validator.validate(db, source, policy, [loads[kind]], dry_run=not apply)[0]
        rid, checks = run.quality_run_id if apply else None, run.results
    counts = Counter(r.status for r in checks)
    item = dict(loads=loads, rules_version=policy["version"], quality_run_id=rid,
                status="reused" if latest else "created" if apply else "planned",
                counts={s: counts[s] for s in ("pass", "warn", "fail")},
                warnings=[f"{r.scope}.{r.rule_code}" for r in checks if r.status == "warn"],
                errors=[f"{r.scope}.{r.rule_code}" for r in checks if r.status == "fail"])
    report.append(item)
    if counts["fail"]:
        item["decision"] = "blocked"
        raise Blocked("Критическое нарушение качества")
    return rid


def process(db, kind, source, policy, objects, apply, stage):
    groups = [objects] if kind == "bank" else [[o] for o in objects]
    quality = stage["quality"] = []
    ids = [control(db, kind, source, policy, group, apply, quality) for group in groups]
    if None in ids:
        stage["reason"] = "Для публикации нужен сохранённый контроль"
        return "planned"
    # Публикация сама проверяет точный набор и снимки в своей транзакции.
    # При полном совпадении предусмотренный в ней план пуст, INSERT не выполняется.
    try:
        if kind == "bank":
            loads = quality[0]["loads"]
            publications = [core_publisher.publish(db, source, policy, loads["train"],
                                                   loads["test"], dry_run=not apply)]
        else:
            publications = PUBLISHERS[kind].publish(db, source, policy,
                                                    [o["load_id"] for o in objects], dry_run=not apply)
    except (core_publisher.Blocked, calendar_publisher.Blocked, fx_publisher.Blocked) as exc:
        stage["publication_status"] = "blocked"
        raise Blocked(str(exc)) from exc
    stage["publication"] = publications
    if [p["quality_run_id"] for p in publications] != ids:
        raise Blocked("Во время публикации изменился запуск контроля")
    for item, pub in zip(quality, publications, strict=True):
        item["decision"] = pub["decision"]
    if kind == "bank":
        missing = any(publications[0]["planned"].values())
    else:
        missing = any(p["planned"] or p["lineage_planned"] for p in publications)
    if missing and not apply:
        stage["reason"] = "В core или Data Lineage есть недостающие записи"
        return "planned"
    changed = missing or any(q["status"] == "created" for q in quality)
    return "success" if changed else "reused"
