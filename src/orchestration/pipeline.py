"""Единый последовательный запуск подготовки данных."""
import json
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

import requests

from scripts.check_infrastructure import check_objects
from src.metadata.recovery import recover
from src.utils.config import ROOT, load_settings
from src.utils.database import check_connection, engine_scope
from .integration import require_coverage, verify
from .quality import RULES, process
from .session import Blocked, pipeline_session
from .sources import resolve, specs

STAGES = ("init", "recovery", "bank", "calendar", "fx", "integration", "report")


def now():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def stage(report, name):
    item = report["stages"][name]
    start = perf_counter()
    item.update(status="success")
    try:
        yield item
    except (Exception, KeyboardInterrupt) as exc:
        item["status"] = "blocked" if isinstance(exc, Blocked) else "failed"
        raise
    finally:
        item["seconds"] = round(perf_counter()-start, 4)


def require(ok, label):
    if not ok:
        raise Blocked(f"Не пройдена проверка БД — {label}")


def execute(stack, report, engine, settings, apply, refresh):
    with stage(report, "init"):
        cfg = settings or load_settings()
        if engine is None:
            engine = stack.enter_context(engine_scope(cfg))
        db = stack.enter_context(pipeline_session(engine, apply))
        info = check_connection(db)
        require(info["username"] == cfg.user and not info["rolsuper"], "прикладная роль")
        with db.connect() as conn:
            check_objects(conn, require)
        for split, path in cfg.csv.files.items():
            if not path.is_file():
                raise Blocked(f"Нет исходного CSV для {split}")
        policies = {kind: module.read_policy() for kind, module in RULES.items()}
        http = stack.enter_context(requests.Session()) if refresh else None
        if http is not None:
            http.trust_env = False
    with stage(report, "recovery") as diagnostic:
        diagnostic["result"] = recover(db, cfg.recovery_min_age_seconds)
        if diagnostic["result"]["running"]:
            raise Blocked("Есть running. Проверьте незавершённые попытки отдельно")
    versions = report["versions"]
    pending = False
    for kind, source in (("bank", cfg.csv), ("calendar", cfg.calendar), ("fx", cfg.fx)):
        with stage(report, kind) as item:
            if kind != "bank" and report["stages"]["bank"]["status"] == "planned":
                item.update(status="planned", reason="Ожидается публикация банковской пары и шкалы дат")
                continue
            objects = versions[kind] = []
            for key, fields in specs(db, cfg, kind):
                obj = dict(source=source.source_code, object_key=key, **fields)
                objects.append(obj)
                resolve(db, source, kind, obj, apply, http)
            if any(o["status"] == "planned" for o in objects):
                item.update(status="planned", reason="Сначала требуется загрузить новые версии")
            else:
                item["status"] = process(db, kind, source, policies[kind], objects, apply, item)
            pending |= item["status"] == "planned"
    with stage(report, "integration") as item:
        if pending:
            item.update(status="planned", reason="Ожидается публикация выбранных версий")
            return "planned"
        horizon = policies["bank"]["horizon"]
        item["metrics"] = verify(db, versions, cfg.fx.currencies)
        require_coverage(item["metrics"], versions, horizon)
    return "success"


def summary(report):
    lines = [f"Запуск {report['pipeline_run_id']}  {report['mode']}  {report['sources']}",
             f"Итог {report['status']}  {report['seconds']:.3f} с"]
    for name, item in report["stages"].items():
        lines.append(f"{name:12} {item['status']:12} {item['seconds']:.3f} с  " + item.get("reason", ""))
        for obj in report["versions"].get(name, []):
            lines.append(f"  {obj['object_key']}  load_id={obj.get('load_id', '—')}  "
                         f"{obj.get('status', '—')}")
        for q in item.get("quality", []):
            lines.append(f"  DQ {q['quality_run_id'] or '—'}  {q['status']}  "
                         f"{q.get('decision', '—')}  warn={q['counts']['warn']}")
        if "result" in item:
            lines.append("  " + "  ".join(f"{k}={item['result'][k]}" for k in
                                          ("running", "active", "candidates", "ambiguous")))
        if "metrics" in item:
            lines.append("  " + "  ".join(f"{k}={v}" for k,v in item["metrics"].items()))
    lines.append("  ".join(f"{k}={v}" for k,v in report["totals"].items()))
    return "\n".join(lines + report["errors"])


def run_pipeline(*, apply=False, refresh=False, engine=None, settings=None, directory=None):
    if type(apply) is not bool or type(refresh) is not bool:
        raise ValueError("Недопустимый режим")
    started = perf_counter()
    run_id = str(uuid4())
    stages = {name: dict(status="skipped", seconds=0) for name in STAGES}
    report = dict(pipeline_run_id=run_id, started_at=now(), stages=stages, versions={},
                  mode="apply" if apply else "dry-run", sources="refresh" if refresh else "offline",
                  errors=[])
    folder = (directory or ROOT / "reports/pipeline") / run_id
    folder.mkdir(parents=True, exist_ok=False)
    try:
        with ExitStack() as stack:
            report["status"] = execute(stack, report, engine, settings, apply, refresh)
    except (Exception, KeyboardInterrupt) as exc:
        blocked = isinstance(exc, Blocked)
        report["status"] = "blocked" if blocked else "failed"
        message = str(exc) if blocked else f"Выполнение прервано ({type(exc).__name__})"
        report["errors"].append(message)
        for item in stages.values():
            if item["status"] == "skipped":
                item["reason"] = "Остановка предыдущего этапа"
            elif item["status"] in ("failed", "blocked"):
                item["reason"] = message

    with stage(report, "report"):
        stages["report"].pop("reason", None)
        objects = [o for group in report["versions"].values() for o in group]
        checks = [q for item in stages.values() for q in item.get("quality", [])]
        warnings = sum(q["counts"]["warn"] for q in checks)
        bank = stages["bank"].get("publication", [{}])[0].get("added", {})
        external = [p for k in ("calendar", "fx") for p in stages[k].get("publication", [])]
        edges = bank.get("data_lineage", 0)
        report["totals"] = dict(core_added=sum(bank.values()) - edges + sum(p["added"] for p in external),
                                lineage_added=edges + sum(p["lineage_added"] for p in external),
                                objects_reused=sum(o.get("status") == "reused" for o in objects),
                                selected_rows=sum(o.get("rows", 0) for o in objects),
                                rows_read=sum(o.get("rows_read", 0) for o in objects),
                                staging_added=sum(o.get("rows_added", 0) for o in objects),
                                controls_reused=sum(q["status"] == "reused" for q in checks),
                                controls_created=sum(q["status"] == "created" for q in checks),
                                warnings=warnings)
        if warnings and report["status"] == "success":
            report["status"] = "success_with_warnings"
        report["finished_at"] = now()
        report["seconds"] = round(perf_counter()-started, 4)
    (folder/"report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    (folder/"summary.txt").write_text(summary(report)+"\n", encoding="utf-8")
    return report
