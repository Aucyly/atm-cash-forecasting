import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text
from src.forecasting.storage import publish, submission, verify_rows, artifacts


def test_storage(empty_core_db):
    db = empty_core_db
    with db.begin() as c:
        c.exec_driver_sql("""
        INSERT INTO metadata.load_log(load_id,source_code,object_key,status) VALUES (-1,'demo','train','success');
        INSERT INTO core.dim_calendar SELECT date '2021-01-01'+i FROM generate_series(0,40) i;
        INSERT INTO core.dim_atm VALUES ('a',-1),('b',-1);
        INSERT INTO core.fact_withdrawals VALUES ('a','2021-01-01',0,'train',-1);
        INSERT INTO core.forecast_periods(atm_id,start_day,purpose) VALUES
        ('a','2021-01-15','blind'),('b','2021-01-16','blind')
        """)
    meta = dict(uid="demo", code=["abc","def"], digest="demo", loads={"bank":[-1]},
                winner="B", train_before="2020-01-01")
    rows = pd.concat([pd.DataFrame(dict(atm_id=a, start="2021-01-"+day, purpose=p, step=range(1,15),
                                         pred=np.arange(14.), variant="B", actual=np.nan))
                      for a, day, p in (("a","01","validation"),("a","15","blind"),("b","16","blind"))])
    sample = pd.DataFrame(dict(atm_id=[f"{a}_{i}" for a in "ba" for i in range(14,0,-1)], yhat=0))
    assert submission(rows, sample).yhat.iloc[0] == 13
    assert publish(db, rows, meta) == 3
    assert publish(db, rows, meta) == 0
    with pytest.raises(ValueError):
        publish(db, rows.assign(pred=33.), meta)
    with db.connect() as c:
        assert c.scalar(text("select count(*) from core.forecasts")) == 42
        assert c.scalar(text("select count(*) from mart.mart_forecasting where purpose='blind' and target is null")) == 28
        assert c.scalar(text("select count(*) from core.evaluation where wape_pct is null")) == 1
        assert c.scalar(text("select count(*) from metadata.data_lineage")) == 3
    for bad in (rows.iloc[1:], rows.assign(actual=0), rows.assign(pred=np.inf), rows.assign(pred=-1)):
        with pytest.raises(ValueError):
            verify_rows(bad)


def test_tampering(tmp_path):
    (tmp_path/"d.ubj").write_bytes(b"bad")
    with pytest.raises(ValueError):
        artifacts({"versions":{"D":{"file":"d.ubj", "sha256":"invalid"}}}, tmp_path)
