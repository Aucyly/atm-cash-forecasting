import numpy as np
import pandas as pd
import pytest
from src.forecasting.models import metrics, predict, sarima, fit


def test_metrics():
    assert metrics([0, np.nan], [1, 0])["WAPE"] is None
    r = metrics([0, 10, np.nan], [1, 9, 5])
    assert (r["WAPE"], r["MAE"], r["RMSE"], r["n"]) == (20, 1, 1, 2)
    with pytest.raises(ValueError):
        metrics([0], [np.inf])


def test_fallback():
    x = pd.DataFrame(dict(weekly=[np.nan]*14, weekday_mean=np.nan, mean28=np.nan))
    for variant in "ABC":
        y, reasons = predict(variant, x, np.full((1, 180), np.nan), 4.)
        assert np.all(y == 4) and all(reasons)
    assert sarima(np.ones((1, 180)))[1][0] == "singular"
    assert sarima(1.05**np.arange(180)[None, :])[1][0] == "unstable"


def test_reproduction():
    frame = pd.DataFrame(dict(mean28=np.ones(140), count28=28, weekday_mean=1, horizon=np.tile(np.arange(14), 10)))
    def run():
        model = fit(frame, np.arange(140), "D", 3)
        return predict("D", frame, np.ones((10, 180)), 1, model)[0]
    np.testing.assert_array_equal(run(), run())
