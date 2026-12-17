"""Атомарная запись и чтение контроля для выбранных загрузок."""
import json
from dataclasses import asdict

from sqlalchemy import text

from src.quality.bank_snapshot import VERSION, snapshot
from src.quality.results import SPLITS, Result, decision, fingerprint, manifest, validate_policy


def validate_set(results, loads, policy):
    expected = manifest(policy)
    for r in results:
        rule = expected.pop(f"{r.scope}:{r.rule_code}", None)
        if (not rule or r.load_id != loads["train" if r.scope == "pair" else r.scope]
                or r.category != rule["category"] or r.severity != rule["severity"]
                or r.checked < 0 or r.failed_count < 0
                or r.status != (rule["severity"] if r.failed_count else "pass")):
            raise ValueError("Несогласованный результат контроля")
    if expected:
        raise ValueError("Неполный контроль")


def save(conn, run, policy):
    validate_set(run.results, run.loads, policy)
    if run.dry_run:
        raise ValueError("Запись пробного запуска запрещена")
    meta = run.metadata()
    if "calendar" in run.loads:
        meta["source_type"] = "calendar"
    if "fx" in run.loads:
        meta.update(source_type="fx", **run.summaries["object"])
    meta["manifest"] = sorted(manifest(policy))
    batch = []
    for r in run.results:
        fields = asdict(r)
        fields["details"] = json.dumps({**meta, **fields}, ensure_ascii=False, default=str)
        batch.append(fields)
    conn.execute(text("""
        INSERT INTO metadata.data_quality_log
          (load_id, rule_code, category, failed_count, status, action_taken, details)
        VALUES (:load_id,:rule_code,:category,:failed_count,:status,:action,CAST(:details AS jsonb))
    """), batch)


def latest_complete(conn, loads, policy, source):
    """Не откатываемся к старому допуску при неполном последнем запуске."""
    validate_policy(policy)
    return read_complete(conn, loads, policy, fingerprint(policy, source))


def read_complete(conn, loads, policy, signature, *, context=None):
    rows = conn.execute(text("""
        WITH last_run AS (
          SELECT details->>'quality_run_id' AS id FROM metadata.data_quality_log
          WHERE details->'loads'=CAST(:loads AS jsonb)
          ORDER BY check_id DESC LIMIT 1
        )
        SELECT q.* FROM metadata.data_quality_log q JOIN last_run r
          ON q.details->>'quality_run_id'=r.id
    """), {"loads": json.dumps(loads)}).mappings().all()
    results = []
    expected = sorted(manifest(policy))
    for row in rows:
        d = row["details"]
        if (("calendar" in loads and d.get("source_type") != "calendar")
                or any(d.get(k) != v for k,v in (context or {}).items())
                or d.get("signature") != signature or d.get("rules_version") != policy["version"]
                or d.get("loads") != loads or d.get("dry_run") is not False
                or d.get("total") != len(rows) or d.get("manifest") != expected
                or any(d.get(k) != row[k] for k in ("rule_code","category","load_id","status","failed_count"))):
            return None
        try:
            results.append(Result(**{k: d[k] for k in Result.__annotations__}))
        except KeyError:
            return None
    try:
        validate_set(results, loads, policy)
    except (ValueError, TypeError, KeyError):
        return None
    return rows[0]["details"]["quality_run_id"], results


def bank_gate(conn, loads, policy, source):
    """Решение, последний контроль и безопасная причина блокировки."""
    latest = latest_complete(conn, loads, policy, source)
    retry = "Повторите контроль качества пары train и test."
    if not latest:
        return "blocked", None, f"Нет полного актуального контроля. {retry}"
    results = latest[1]
    verdict = decision([r.status for r in results])
    if verdict == "blocked":
        return verdict, latest, f"Критические нарушения. {retry}"
    metrics = {r.scope: r.metrics for r in results if r.rule_code == "artifact_ok"}
    for split in SPLITS:
        load = loads[split]
        info = metrics[split]
        saved = info.get("snapshot") if isinstance(info, dict) else None
        label = f"{split} load_id={load}"
        if saved is None:
            return "blocked", latest, f"{label}: нет отпечатка в журнале. {retry}"
        if (not isinstance(saved, dict) or saved.get("version") != VERSION
                or saved.get("algorithm") != "SHA-256"
                or type(saved.get("load_id")) is not int or saved["load_id"] != load
                or type(saved.get("rows")) is not int):
            return "blocked", latest, f"{label}: неверный формат отпечатка. {retry}"
        if saved != snapshot(conn, load):
            return "blocked", latest, f"{label}: отпечаток не совпадает. {retry}"
    return verdict, latest, None


def publication_decision(conn, loads, policy, source):
    return bank_gate(conn, loads, policy, source)[0]
