"""Одна физическая сессия для независимых транзакций компонентов."""
from contextlib import contextmanager

from sqlalchemy import event, text

# Пространство (int, int) не пересекается с ключами bigint попыток и артефактов.
KEY = (0x504153, 1)


class Blocked(ValueError):
    """Сообщение для отчёта, без исходных значений и исключений драйвера."""


class Session:
    """Минимальный интерфейс Engine для последовательных connect() и begin()."""

    def __init__(self, conn):
        self.conn = conn

    @contextmanager
    def connect(self):
        try:
            yield self.conn
        finally:
            if self.conn.in_transaction():
                self.conn.rollback()

    @contextmanager
    def begin(self):
        with self.conn.begin():
            yield self.conn


@contextmanager
def pipeline_session(engine, apply):
    with engine.connect() as conn:
        if not apply:
            @event.listens_for(conn, "begin")
            def read_only(connection):
                connection.exec_driver_sql("SET TRANSACTION READ ONLY")

            yield Session(conn)
            return

        driver = conn.connection.driver_connection
        try:
            with conn.begin():
                if not conn.scalar(text("SELECT pg_try_advisory_lock(:a,:b)"),
                                   dict(a=KEY[0], b=KEY[1])):
                    raise Blocked("Другой процесс подготовки уже выполняется")

            def verify(connection):
                if connection.invalidated or connection.connection.driver_connection is not driver:
                    raise Blocked("Серверная сессия процесса потеряна")
                with driver.cursor() as cursor:
                    cursor.execute("""
                        SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
                          AND pid=pg_backend_pid() AND granted AND mode='ExclusiveLock'
                          AND objsubid=2 AND classid=%s AND objid=%s)
                    """, KEY)
                    if not cursor.fetchone()[0]:
                        raise Blocked("Блокировка процесса потеряна")

            @event.listens_for(conn, "before_cursor_execute")
            def before(connection, cursor, statement, params, context, many):
                # Сначала устанавливаются изоляция и табличные блокировки, затем снимок.
                if not statement.lstrip().upper().startswith(("SET ", "LOCK ")):
                    verify(connection)

            event.listen(conn, "commit", verify)
            yield Session(conn)
        finally:
            # Физическое закрытие исключает возврат сессионного ключа в пул
            # и откатывает незавершённую транзакцию даже при потере защиты.
            conn.invalidate()
