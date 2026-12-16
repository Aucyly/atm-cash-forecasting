"""Связи на уровне версии источника. Вызывается под блокировкой публикации."""
from sqlalchemy import text

STAGE = "staging.withdrawals"
EDGES = (
    ("raw.artifacts", STAGE, "Разбор CSV с сохранением номера строки (ретроспективно)", "csv/1"),
    (STAGE + ".atm_id", "core.dim_atm.atm_id", "Уникальные исходные идентификаторы", "core/1"),
    (STAGE + ".value_day", "core.dim_calendar.calendar_day", "Непрерывная шкала дат", "core/1"),
    (STAGE + ".target", "core.fact_withdrawals.target", "Известные суммы без округления", "core/1"),
)
BLIND = (STAGE, "core.forecast_periods", "Последние 14 календарных дней test по устройству", "core/1")


def missing_edges(conn, loads):
    missing = []
    for split, load in loads.items():
        for up, down, description, version in EDGES + ((BLIND,) if split == "test" else ()):
            edge = dict(up=up, down=down, description=description, version=version, load=load)
            rows = conn.execute(text("""
                SELECT transformation FROM metadata.data_lineage
                WHERE upstream=:up AND downstream=:down AND load_id=:load
                  AND code_version=:version AND run_id IS NULL
            """), edge).scalars().all()
            if not rows:
                missing.append(edge)
            elif rows != [description]:
                raise ValueError("Несогласованные связи происхождения")
    return missing


def register(conn, edges):
    if edges:
        conn.execute(text("""
            INSERT INTO metadata.data_lineage
                (upstream, downstream, transformation, code_version, load_id)
            VALUES (:up, :down, :description, :version, :load)
        """), edges)
