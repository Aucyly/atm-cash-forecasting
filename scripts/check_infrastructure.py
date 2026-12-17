"""Диагностика без записи в базу."""
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text

from src.utils.config import ConfigError, load_settings
from src.utils.database import check_connection, engine_scope
from src.utils.logger import configure_logging

TABLES = {
    "raw": "artifacts",
    "staging": "withdrawals calendar_days fx_rates",
    "metadata": "load_log data_quality_log data_lineage",
    "core": ("dim_atm dim_calendar calendar_flags fx_rates fact_withdrawals "
             "forecast_periods model_versions forecast_runs forecasts evaluation"),
}
VIEWS = {"mart_features", "mart_forecasting", "mart_operations"}


def require(ok, label):
    if not ok:
        raise RuntimeError(label)
    print(f"[OK] {label}")


def check_objects(conn, require=require):
    roles = conn.execute(text("""
        SELECT nspname, has_schema_privilege(oid,'USAGE') FROM pg_namespace
    """)).all()
    require(set(TABLES) | {"mart"} <= {n for n, ok in roles if ok}, "Схемы и доступ USAGE — 5/5")
    rows = conn.execute(text("""
        SELECT nspname || '.' || relname AS name, relkind,
               has_table_privilege(c.oid,'SELECT') AS readable,
               has_table_privilege(c.oid,'INSERT') AS writable,
               has_table_privilege(c.oid,'UPDATE') AS editable
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE relkind IN ('r','v') AND nspname IN ('raw','staging','metadata','core','mart')
    """)).all()
    tables = {f"{s}.{t}" for s, names in TABLES.items() for t in names.split()}
    require({r.name for r in rows if r.relkind == "r"} == tables, "Таблицы — 17/17")
    require({r.name for r in rows if r.relkind == "v"} == {"mart."+v for v in VIEWS},
            "Представления — 3/3")
    updates = {"metadata.load_log", "core.forecast_runs", "core.forecasts"}
    require(all(r.readable and (r.name not in tables or r.writable)
                and (r.name not in updates or r.editable) for r in rows),
            "Права SELECT, INSERT и UPDATE")
    require(conn.scalar(text("""
        SELECT bool_and(has_sequence_privilege(
            pg_get_serial_sequence(table_schema || '.' || table_name, column_name), 'USAGE'))
        FROM information_schema.columns
        WHERE is_identity='YES' AND table_schema IN ('metadata','core','raw')
    """)), "Доступ к последовательностям")
    conn.execute(text("SELECT load_id, status FROM metadata.load_log LIMIT 0"))
    require(True, "Журнал metadata.load_log доступен")


def main():
    stage = "конфигурация"
    logger = None
    try:
        settings = load_settings()
        require(True, "Конфигурация загружена")
        stage = "каталоги и журнал"
        logger = configure_logging(settings)
        for key, path in settings.paths.items():
            if not path.is_dir():
                raise RuntimeError(f"Недоступен каталог {key}")
            next(path.iterdir(), None)
        require(True, "Каталоги данных и журналов доступны")
        file = settings.paths["logs"] / "pas.log"
        probe = logging.getLogger("src.check_infrastructure")
        probe.log(max(logger.level, logging.INFO), "Проверка инфраструктуры")
        with file.open("rb") as stream:
            stream.seek(max(0, file.stat().st_size - 512))
            require(stream.read().rstrip().endswith("Проверка инфраструктуры".encode()),
                    "Файловый журнал UTF-8")
        stage = "подключение к PostgreSQL"
        with engine_scope(settings) as engine:
            info = check_connection(engine)
            require(info["version"].startswith("16."), f"PostgreSQL {info['version'].split()[0]}")
            require(info["database"] == "atm_forecasting", "База atm_forecasting")
            require(info["username"] == "atm_app" and not info["rolsuper"],
                    "Роль atm_app без прав суперпользователя")
            stage = "структура и права PostgreSQL"
            with engine.connect() as conn:
                check_objects(conn)
        print("Проверка завершена успешно.")
        return 0
    except Exception as exc:
        reason = str(exc) if type(exc) in (ConfigError, RuntimeError) else type(exc).__name__
        if logger:
            logger.error("Ошибка диагностики на этапе %s (%s)", stage, type(exc).__name__)
        print(f"[Ошибка] {stage} — {reason}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
