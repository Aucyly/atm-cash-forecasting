"""Жизненный цикл попытки. Владелец транзакции — контекст loading."""
import logging
from contextlib import contextmanager
from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import DBAPIError

from src.utils.database import transaction

log = logging.getLogger(__name__)


class LoadStateError(RuntimeError):
    """Попытка отсутствует или уже завершена."""


# Зарезервировано только для running. При любом штатном завершении заменяется.
GUARD = "pas:session-lock/v1"


def _register(conn, source, key, artifact, marker=None):
    return conn.scalar(text("""
        INSERT INTO metadata.load_log (source_code, object_key, artifact_id, error_message)
        VALUES (:source, :key, :artifact, :marker) RETURNING load_id
    """), dict(source=source, key=key, artifact=artifact, marker=marker))


def start_load(engine: Engine, source_code: str, object_key: str, artifact_id=None) -> int:
    """Низкоуровневая регистрация без защиты. Восстановление её не изменяет."""
    with transaction(engine) as conn:
        load_id = _register(conn, source_code, object_key, artifact_id)
    log.info("Попытка зарегистрирована", extra={"load_id": load_id})
    return load_id


@contextmanager
def _guarded(conn, source, key, artifact):
    # Отрицательный ключ не пересекается с положительными artifact_id.
    try:
        with conn.begin():
            load = _register(conn, source, key, artifact, GUARD)
            if load <= 0 or not conn.scalar(text(
                "SELECT pg_try_advisory_lock(CAST(:key AS bigint))"), {"key": -load}
            ):
                raise LoadStateError("Не удалось защитить попытку")
    except BaseException:
        # Даже при неопределённом результате COMMIT нельзя вернуть сессию с lock в пул.
        conn.invalidate()
        raise
    try:
        log.info("Попытка зарегистрирована", extra={"load_id": load})
        yield load
    finally:
        if not conn.invalidated and not conn.closed:
            try:
                with conn.begin():
                    if not conn.scalar(text("SELECT pg_advisory_unlock(CAST(:key AS bigint))"),
                                       {"key": -load}):
                        raise LoadStateError("Блокировка попытки утрачена")
            except BaseException:
                conn.invalidate()
                raise


def require_guard(conn: Connection, load_id: int):
    """После переподключения Connection.invalidated снова False. Проверяем сам ключ."""
    # Для bigint PostgreSQL хранит в pg_locks две 32-битные части ключа и objsubid=1.
    key = -load_id
    if conn.invalidated or not conn.scalar(text("""
        SELECT EXISTS (
            SELECT FROM pg_locks
            WHERE locktype='advisory' AND pid=pg_backend_pid() AND granted
              AND mode='ExclusiveLock' AND objsubid=1
              AND classid::bigint=:high AND objid::bigint=:low
        )
    """), dict(high=(key >> 32) & 0xffffffff, low=key & 0xffffffff)):
        raise LoadStateError("Сессия загрузки потеряна или блокировка отсутствует")


def previous_success(conn: Connection, source_code: str, object_key: str, sha256: str):
    """Последний успешный load_id для точной версии объекта либо None."""
    return conn.scalar(text("""
        SELECT l.load_id FROM metadata.load_log l
        JOIN raw.artifacts a USING (artifact_id, source_code, object_key)
        WHERE l.source_code=:source AND l.object_key=:key AND a.sha256=:digest
          AND l.status='success'
        ORDER BY l.finished_at DESC, l.load_id DESC LIMIT 1
    """), {"source": source_code, "key": object_key, "digest": sha256})


def _finish(conn, load_id, status, rows_read, rows_written, artifact_id=None, error=None):
    result = conn.execute(text("""
        UPDATE metadata.load_log
        SET status=:status, finished_at=clock_timestamp(), rows_read=:read,
            rows_written=:written, artifact_id=coalesce(:artifact, artifact_id),
            error_message=:error
        WHERE load_id=:id AND status='running'
    """), {"id": load_id, "status": status, "read": rows_read, "written": rows_written,
           "artifact": artifact_id, "error": error})
    if result.rowcount != 1:
        raise LoadStateError("Попытка отсутствует или уже завершена")


def succeed(conn: Connection, load_id: int, rows_read: int, rows_written: int, artifact_id=None):
    """Вызывать внутри той же транзакции, что и запись данных."""
    _finish(conn, load_id, "success", rows_read, rows_written, artifact_id)


def skip(conn: Connection, load_id: int, rows_read=0, artifact_id=None):
    _finish(conn, load_id, "skipped", rows_read, 0, artifact_id)


def fail(engine: Engine | Connection, load_id: int, exc: Exception, rows_read=None):
    # Не сохраняем текст исключения драйвера с SQL, параметрами или исходной строкой.
    message = f"Ошибка обработки ({type(exc).__name__})"
    if isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None):
        message += f" SQLSTATE={exc.orig.sqlstate}"
    if isinstance(engine, Connection):
        if engine.invalidated:
            raise LoadStateError("Сессия загрузки потеряна")
        with engine.begin():
            require_guard(engine, load_id)
            _finish(engine, load_id, "failed", rows_read, 0, error=message)
    else:
        with transaction(engine) as conn:
            _finish(conn, load_id, "failed", rows_read, 0, error=message)
    log.error(message, extra={"load_id": load_id})


@dataclass
class Attempt:
    load_id: int
    connection: Connection
    artifact_id: int | None
    rows_read: int = 0
    rows_written: int = 0
    skipped: bool = False


@contextmanager
def loading(engine: Engine, source_code: str, object_key: str, artifact_id=None,
            *, prepare: Callable[[int, Connection], int] | None = None):
    """Начало фиксируется отдельно. Не вызывать commit/rollback из тела контекста."""
    with engine.connect() as conn, _guarded(conn, source_code, object_key, artifact_id) as load_id:
        attempt = None
        try:
            if prepare is not None:
                artifact_id = prepare(load_id, conn)
            if conn.invalidated:
                raise LoadStateError("Сессия загрузки потеряна")
            with conn.begin():
                require_guard(conn, load_id)
                attempt = Attempt(load_id, conn, artifact_id)
                yield attempt
                require_guard(conn, load_id)
                if attempt.skipped:
                    if attempt.rows_written:
                        raise ValueError("Нельзя пропустить загрузку с записанными строками")
                    skip(conn, load_id, attempt.rows_read, attempt.artifact_id)
                else:
                    succeed(conn, load_id, attempt.rows_read, attempt.rows_written, attempt.artifact_id)
        except Exception as exc:
            try:
                count = attempt.rows_read if attempt else None
                fail(conn, load_id, exc, count if type(count) is int and 0 <= count < 2**63 else None)
            except Exception:
                log.error("Не удалось зафиксировать статус failed", extra={"load_id": load_id})
            raise
        log.info("Загрузка пропущена" if attempt.skipped else "Загрузка завершена",
                 extra={"load_id": load_id})
