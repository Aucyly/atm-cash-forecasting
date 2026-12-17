import numpy as np
import pandas as pd
import pytest

from src.forecasting.features import Panel, CAL, FX, features, training


def test_cutoff():
    dates = pd.date_range("2020-01-01", periods=100)
    v = pd.DataFrame({"a": np.arange(100.), "b": np.arange(100.)}, index=dates)
    p = Panel(v, pd.DataFrame(False, index=dates, columns=CAL),
              pd.DataFrame({"USD": range(100), "EUR": range(100)}, index=dates), None, {}, "")
    v.iloc[69, 0] = np.nan
    v.iloc[63, 0] = 0
    x = features(p, dates[70], ["a"])
    assert x.lag1.isna().all() and (x.lag7 == 0).all() and (x.gap_tail == 1).all()
    assert x.count28.eq(27).all() and x.weekday_mean[0] == x.weekday_mean[7]
    assert x.USD.eq(69).all() and features(p, dates[70], ["a"], 3).EUR.eq(67).all()
    a, b = training(p, dates[70], ["a", "b"])
    assert b.max() < 70
    v.iloc[70:] = 999
    p.rates.iloc[70:] = 999
    pd.testing.assert_frame_equal(x, features(p, dates[70], ["a"]))
    c, d = training(p, dates[70], ["a", "b"])
    pd.testing.assert_frame_equal(a, c)
    np.testing.assert_array_equal(b, d)
    with pytest.raises(ValueError):
        features(p, dates[70], ["a"], 0)
