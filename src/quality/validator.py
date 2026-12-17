"""Согласованный снимок двух загрузок, с потоковой сверкой строк."""
from time import perf_counter

from sqlalchemy import text

from src.metadata import quality_log
from src.quality import rules
from src.quality.bank_snapshot import snapshot
from src.quality.results import Result, Run, SPLITS, fingerprint, manifest, validate_policy
from src.utils.database import transaction


def select_loads(conn, source, requested):
    ids = {}
    for split in SPLITS:
        selected = requested.get(split)
        if selected is None:
            selected = conn.scalar(text("""
                SELECT max(load_id) FROM metadata.load_log
                WHERE source_code=:source AND object_key=:key AND status='success'
            """), {"source": source.source_code, "key": source.keys[split]})
        if not selected or conn.scalar(text(
                "SELECT status FROM metadata.load_log WHERE load_id=:id"
        ), {"id": selected}) != "success":
            raise ValueError(f"Нет успешной загрузки {split}")
        ids[split] = selected
    if ids["train"] == ids["test"]:
        raise ValueError("Нужны две разные загрузки")
    return ids


def measure(conn, run, policy, source, split):
    horizon, window = policy["horizon"], policy["window"]
    lo, hi = policy["archive"][split]
    params = dict(id=run.loads[split], split=split, source=source.source_code,
                  key=source.keys[split], allowed=policy["allowed_splits"], lo=lo, hi=hi,
                  horizon=horizon, window=window, pattern=policy["id_pattern"])
    link = conn.execute(rules.LINKS, params).mappings().one()
    stats = dict(conn.execute(rules.PROFILE, params).mappings().one())
    stats.update(conn.execute(rules.DUPLICATES, params).mappings().one())
    devices = conn.execute(rules.CALENDAR, params).mappings().all()
    # В локальных таблицах достаточно номера устройства в отсортированной выборке.
    for index, row in enumerate(devices, 1):
        run.gaps.append(dict(split=split, atm_no=index, **{k: row[k] for k in
                             ("first_day","end_day","days","gaps","intervals","longest")}))
        if split == "test":
            run.periods.append(dict(atm_no=index, **{k: row[k] for k in
                ("start_day","end_day","horizon_days","known_in_horizon","expected_blanks",
                 "unexpected","history_days","window_days","window_rows")}))
    n = stats["rows"]
    run.summaries[split] = {k: stats[k] for k in
        ("rows","atms","known","nulls","zeros","negative","first_day","last_day","minimum","maximum")}
    values = {}

    def add(code, failed, checked=n, **metrics):
        values[code] = (int(failed), checked, metrics)

    for code in ("atm_null","atm_blank","day_null","invalid","bad_day","bad_target","bad_id",
                 "inconsistent","split_invalid","split_mismatch","spaces","format","negative",
                 "special","outside"):
        add(code, stats[code])
    add("amounts", 0, zeros=stats["zeros"], minimum=stats["minimum"], maximum=stats["maximum"])
    add("dup_key", stats["dup_key"], stats["key_groups"], extra_rows=stats["extra"])
    add("dup_full", stats["dup_full"], stats["full_groups"], extra_rows=stats["full_extra"])
    add("conflict", stats["conflict"], stats["key_groups"])
    add("dup_no", stats["dup_no"])
    add("gaps", sum(d["gaps"] for d in devices), len(devices),
        affected=sum(d["gaps"] > 0 for d in devices),
        intervals=sum(d["intervals"] for d in devices),
        longest=max((d["longest"] for d in devices), default=0))
    if split == "train":
        add("unexpected", stats["nulls"])
    else:
        size = len(devices)
        starts = [d["start_day"] for d in devices]
        ends = [d["end_day"] for d in devices]
        depths = [d["window_days"] for d in devices]
        history_nulls = sum(d["unexpected"] for d in devices)
        add("unexpected", history_nulls, sum(d["history_rows"] for d in devices))
        add("horizon_dates", sum(d["horizon_days"] != horizon for d in devices), size,
            horizon=horizon, starts=len(set(starts)), first_start=min(starts, default=None),
            last_start=max(starts, default=None), first_end=min(ends, default=None),
            last_end=max(ends, default=None))
        add("horizon_known", sum(d["known_in_horizon"] for d in devices),
            sum(d["horizon_rows"] for d in devices),
            expected_missing=sum(d["expected_blanks"] for d in devices))
        add("history", sum(d["history_days"] == 0 for d in devices), size)
        add("short_window", sum(v < window for v in depths), size, window=window,
            minimum=min(depths, default=None), maximum=max(depths, default=None),
            full=sum(v == window for v in depths))
        add("empty_window", depths.count(0), size, window=window)

    add("load_ok", link["status"] != "success" or link["load_id"] != params["id"], 1)
    add("artifact_ok", not link["artifact_ok"], 1, artifact_id=link["artifact_id"],
        snapshot=snapshot(conn, params["id"]))
    for code in ("identity_ok","hash_ok","successful"):
        add(code, not link[code], 1, artifact_id=link["artifact_id"])
    add("written_ok", link["rows_written"] != n, 1, actual=n, written=link["rows_written"])
    add("read_ok", not (link["rows_read"] == link["rows_written"] and n > 0), 1,
        read=link["rows_read"], written=link["rows_written"])
    add("bounds_ok", (stats["first_day"],stats["last_day"]) != (lo,hi), 1,
        expected_start=lo, expected_end=hi, actual_start=stats["first_day"],
        actual_end=stats["last_day"])
    add("newer", link["newer"], link["later_versions"], received_at=link["received_at"],
        available=link["received_at"] is not None)
    return values


def validate(engine, source, policy, train_id=None, test_id=None, *, dry_run=False):
    started = perf_counter()
    validate_policy(policy)
    with transaction(engine) as conn:
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" +
                             (" READ ONLY" if dry_run else ""))
        ids = select_loads(conn, source, {"train": train_id, "test": test_id})
        run = Run(ids, policy["version"], fingerprint(policy, source), dry_run)
        values = {s: measure(conn, run, policy, source, s) for s in SPLITS}
        common = conn.scalar(rules.OVERLAP, ids)
        unique = sum(s["atms"] for s in run.summaries.values()) - common
        values["pair"] = {"overlap": (common, unique, {"unique_atms": unique})}
        for key, rule in manifest(policy).items():
            scope, code = key.split(":")
            failed, checked, metrics = values[scope][code]
            status = rule["severity"] if failed else "pass"
            run.results.append(Result(
                code, rule["category"], ids["train" if scope == "pair" else scope],
                scope, status, checked, failed, rule["unit"], rule["title"],
                rule["description"], rule["severity"],
                rule["action"] if failed else "Проверено", metrics))
        quality_log.validate_set(run.results, ids, policy)
        run.seconds = round(perf_counter()-started, 3)
        if not dry_run:
            quality_log.save(conn, run, policy)
    return run
