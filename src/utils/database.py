"""Соединения и транзакции PostgreSQL для прикладной роли."""
import logging
from contextlib import contextmanager

from sqlalchemy import URL, Engine, create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from src.utils.config import Settings

log = logging.getLogger(__name__)


def build_engine(settings: Settings) -> Engine:
    if settings.user != "atm_app":
        raise ValueError("Разрешена только роль atm_app")
    url = URL.create("postgresql+psycopg", username=settings.user, password=settings.password,
                     host=settings.host, port=settings.port, database=settings.database)
    return create_engine(
        url, pool_pre_ping=True, pool_size=settings.pool_size,
        max_overflow=settings.max_overflow, pool_timeout=settings.pool_timeout,
        connect_args={"connect_timeout": settings.connect_timeout,
                      "options": f"-c timezone={settings.timezone.key}"},
        echo=False, hide_parameters=True,
    )


@contextmanager
def engine_scope(settings: Settings):
    engine = build_engine(settings)
    try:
        yield engine
    finally:
        engine.dispose()


@contextmanager
def transaction(engine: Engine):
    try:
        with engine.begin() as conn:
            yield conn
    except SQLAlchemyError as exc:
        log.error("Ошибка транзакции БД (%s)", type(exc).__name__)
        raise


def check_connection(engine: Engine) -> dict:
    try:
        with engine.connect() as conn:
            return dict(conn.execute(text("""
                SELECT current_database() AS database, current_user AS username,
                       current_setting('server_version') AS version, rolsuper
                FROM pg_roles WHERE rolname = current_user
            """)).mappings().one())
    except SQLAlchemyError:
        log.error("Не удалось проверить подключение к PostgreSQL")
        raise
