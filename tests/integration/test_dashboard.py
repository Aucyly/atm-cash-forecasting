import pandas as pd
import pytest
from contextlib import nullcontext
from dashboards import data


def test_read_only(empty_core_db, monkeypatch):
    monkeypatch.setattr(data, "engine_scope", lambda cfg: nullcontext(empty_core_db))
    assert data.query(data.PERIODS, purpose="blind").empty
    assert data.query(data.SCORES, period=None).empty
    assert data.query(data.OPERATIONS).empty
    with pytest.raises(pd.errors.DatabaseError) as error:
        data.query("INSERT INTO core.dim_calendar(calendar_day) VALUES ('2021-01-01') RETURNING calendar_day")
    assert error.value.__cause__.orig.sqlstate == "25006"
    assert data.query("SELECT * FROM core.dim_calendar").empty


def test_download():
    frame = pd.DataFrame({"Дата":["2021-01-01"],"Прогноз":[0]})
    assert data.export(frame).decode("utf-8-sig").splitlines() == ["Дата,Прогноз","2021-01-01,0"]
