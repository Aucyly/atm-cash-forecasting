"""Проверки индивидуальных границ на синтетических рядах в pas_test_*."""
import pytest
from sqlalchemy import text


@pytest.fixture
def series(publish_db):
    with publish_db.connect() as conn:
        load = conn.scalar(text("""
            INSERT INTO metadata.load_log(source_code,object_key,status)
            VALUES ('demo','calendar','success') RETURNING load_id
        """))
        conn.execute(text("""
            INSERT INTO core.dim_calendar(calendar_day)
            SELECT DATE '2021-10-01'+i FROM generate_series(-20,200) i
        """))

        def create(name, n, periods):
            params = dict(name=name, load=load, n=n)
            conn.execute(text("INSERT INTO core.dim_atm VALUES (:name,:load)"), params)
            conn.execute(text("""
                INSERT INTO core.fact_withdrawals
                SELECT :name, DATE '2021-10-01'+i, i, 'test', :load FROM generate_series(0,:n-1) i
            """), params)
            for offset, purpose in periods:
                conn.execute(text("""
                    INSERT INTO core.forecast_periods(atm_id,start_day,purpose)
                    VALUES (:name,DATE '2021-10-01'+:offset,:purpose)
                """), dict(name=name, offset=offset, purpose=purpose))

        yield conn, create  # Закрытие соединения откатывает синтетические записи.


def days(conn, name):
    return conn.execute(text("""
        SELECT value_day-DATE '2021-10-01' AS i, target, has_fact, is_gap, is_blind
        FROM mart.mart_features WHERE atm_id=:name ORDER BY value_day
    """), dict(name=name)).all()


@pytest.mark.parametrize("gap", [2, 1, 90, 0])
def test_before_blind(series, gap):
    conn, create = series
    start = 7+gap
    create("demo", 7, [(start, "blind")])
    rows = days(conn, "demo")
    assert len(rows) == start+14
    assert [r.i for r in rows] == list(range(start+14))
    for r in rows:
        assert r.has_fact == (r.i < 7)
        assert r.target == (r.i if r.i < 7 else None)
        assert r.is_gap == (7 <= r.i < start)
        assert r.is_blind == (r.i >= start)
    assert conn.scalar(text("SELECT count(*) FROM core.fact_withdrawals")) == 7


def test_independent_bounds(series):
    conn, create = series
    create("history", 3, [])
    create("early", 4, [(5, "blind"), (50, "blind")])
    create("late", 5, [(30, "blind")])
    create("only_period", 0, [(9, "blind")])
    assert [r.i for r in days(conn, "history")] == [0, 1, 2]
    assert [r.i for r in days(conn, "early")] == [*range(19), *range(50,64)]
    assert [r.i for r in days(conn, "late")] == list(range(44))
    assert [r.i for r in days(conn, "only_period")] == list(range(9,23))


def test_overlapping_purposes(series):
    conn, create = series
    create("overlap", 14, [(0, "validation"), (10, "operational"), (16, "blind")])
    rows = days(conn, "overlap")
    assert [r.i for r in rows] == list(range(30))
    assert all(r.has_fact and r.target == r.i and not r.is_blind for r in rows[:14])
    assert [r.i for r in rows if r.is_gap] == [14, 15]
    assert [r.i for r in rows if r.is_blind] == list(range(16,30))


@pytest.mark.parametrize("purpose", ["validation", "operational"])
def test_other_periods_do_not_extend_history(series, purpose):
    conn, create = series
    create("separate", 2, [(20, purpose)])
    rows = days(conn, "separate")
    assert [r.i for r in rows] == [0, 1, *range(20,34)]
    assert not any(r.is_gap or r.is_blind for r in rows)
