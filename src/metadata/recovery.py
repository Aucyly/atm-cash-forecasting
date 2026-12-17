"""Явное завершение осиротевших попыток без повторной загрузки данных."""
import logging
from collections import Counter

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from src.metadata.load_log import GUARD
from src.utils.config import recovery_age

log = logging.getLogger(__name__)
REASON = "recovery/v1: сессия загрузчика отсутствует, запись данных не подтверждена"

CURRENT = """
    SELECT status, error_message=:marker AS guarded,
           floor(extract(epoch FROM clock_timestamp()-started_at))::bigint AS age,
           finished_at IS NOT NULL OR rows_written IS NOT NULL OR rows_read IS NOT NULL AS partial
    FROM metadata.load_log WHERE load_id=:id
"""

# Все внешние ссылки на попытку. Оригинал raw может быть сохранён до начала staging.
RELATED = text("""
    SELECT EXISTS (SELECT FROM staging.withdrawals WHERE load_id=:id)
        OR EXISTS (SELECT FROM staging.calendar_days WHERE load_id=:id)
        OR EXISTS (SELECT FROM staging.fx_rates WHERE load_id=:id)
        OR EXISTS (SELECT FROM core.dim_atm WHERE first_load_id=:id)
        OR EXISTS (SELECT FROM core.fact_withdrawals WHERE load_id=:id)
        OR EXISTS (SELECT FROM core.calendar_flags WHERE load_id=:id)
        OR EXISTS (SELECT FROM core.fx_rates WHERE load_id=:id)
        OR EXISTS (SELECT FROM metadata.data_lineage WHERE load_id=:id)
        OR EXISTS (SELECT FROM metadata.data_quality_log WHERE load_id=:id)
""")


def _inspect(conn, load, age, apply):
    params = dict(id=load, marker=GUARD, key=-load, age=age, reason=REASON)
    if load <= 0:
        return "ambiguous", "Нестандартный идентификатор"
    if not conn.scalar(text("SELECT pg_try_advisory_xact_lock(CAST(:key AS bigint))"), params):
        return "active", "Ключ занят загрузчиком или другой проверкой"
    # READ COMMITTED даёт свежий снимок после получения ключа. В apply блокируем
    # строку до COMMIT, в том числе от конкурентной вставки внешних ссылок.
    row = conn.execute(text(CURRENT + (" FOR UPDATE SKIP LOCKED" if apply else "")), params).first()
    if not row:
        return "ambiguous", "Строка занята или недоступна"
    if row.status != "running":
        return "finished", "Попытка уже завершена"
    if not row.guarded:
        return "ambiguous", "Нет подтверждения протокола активности"
    if row.age < age:
        return "young", "Не достигнут минимальный возраст"
    if row.partial or conn.scalar(RELATED, params):
        return "ambiguous", "Обнаружены итоговые поля или связанные данные"
    if not apply:
        return "candidate", "Сессия отсутствует, связанных результатов нет"
    updated = conn.scalar(text("""
        UPDATE metadata.load_log
        SET status='failed', finished_at=clock_timestamp(), error_message=:reason, rows_written=0
        WHERE load_id=:id AND status='running' AND error_message=:marker
          AND finished_at IS NULL AND rows_written IS NULL AND rows_read IS NULL
          AND started_at <= clock_timestamp() - :age * interval '1 second'
        RETURNING load_id
    """), params)
    if updated is None:
        return "ambiguous", "Условия завершения изменились"
    return "recovered", REASON


def recover(engine, min_age_seconds, *, load_id=None, apply=False):
    """Каждая попытка проверяется отдельно. При ошибке подключения результат не угадываем."""
    age = recovery_age(min_age_seconds)
    if type(apply) is not bool:
        raise ValueError("Недопустимый режим")
    if load_id is not None and (type(load_id) is not int or not 1 <= load_id < 2**63):
        raise ValueError("Некорректный load_id")
    with engine.begin() as conn:
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        conn.exec_driver_sql("SET LOCAL lock_timeout='500ms'")
        rows = conn.execute(text("""
            SELECT load_id, status,
                   floor(extract(epoch FROM clock_timestamp()-started_at))::bigint AS age
            FROM metadata.load_log
            WHERE CAST(:id AS bigint) IS NULL OR load_id=:id ORDER BY load_id
        """), {"id": load_id}).all()
    mode = "apply" if apply else "dry-run"
    items = []
    if not rows and load_id is not None:
        items.append(dict(load_id=load_id, decision="unknown", reason="Попытка не найдена"))
    for row in rows:
        if row.status != "running":
            if load_id is not None:
                items.append(dict(load_id=row.load_id, decision="finished", reason=row.status))
            continue
        try:
            with engine.begin() as conn:
                conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL READ COMMITTED" +
                                     ("" if apply else " READ ONLY"))
                conn.exec_driver_sql("SET LOCAL lock_timeout='500ms'")
                decision, reason = _inspect(conn, row.load_id, age, apply)
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) not in ("55P03", "40P01"):
                raise
            decision, reason = "ambiguous", "Конфликт блокировок"
        items.append(dict(load_id=row.load_id, age_seconds=row.age, decision=decision, reason=reason))
        log.info("%s %s — %s", mode, decision, reason, extra={"load_id": row.load_id})
    counts = Counter(item["decision"] for item in items)
    return dict(mode=mode, min_age_seconds=age, inspected=len(rows),
                running=sum(row.status == "running" for row in rows),
                active=counts["active"], too_new=counts["young"],
                candidates=counts["candidate"] + counts["recovered"],
                recovered=counts["recovered"], ambiguous=counts["ambiguous"], attempts=items)
