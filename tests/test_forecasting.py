import numpy as np
import pandas as pd

from forecasting.data import features, hourly, split


def minutes(days=12, seed=0):
    rng = np.random.default_rng(seed)
    t = pd.date_range("2025-12-20", periods=days * 1440, freq="1min", tz="UTC")
    close = 90000 * np.exp(np.cumsum(rng.normal(0, 0.0007, len(t))))
    return pd.DataFrame({"time": t, "close": close, "volume": rng.exponential(0.5, len(t))})


def test_target_is_next_hours_volatility():
    h = hourly(minutes())
    f = features(h)
    t = f.index[60]
    assert np.isclose(f.loc[t, "target"], np.log(h.loc[t + pd.Timedelta(hours=1), "rv"]))
    assert np.isclose(f.loc[t, "lrv_1h"], np.log(h.loc[t, "rv"]))


def test_features_do_not_look_ahead():
    """Changing the future must not change today's features."""
    m = minutes()
    base = features(hourly(m))
    cut = pd.Timestamp("2025-12-28", tz="UTC")
    shocked = m.copy()
    late = shocked["time"] >= cut
    shocked.loc[late, "close"] = shocked.loc[late, "close"] * np.exp(
        np.random.default_rng(9).normal(0, 0.01, late.sum())
    )
    after = features(hourly(shocked))
    cols = [c for c in base.columns if c not in ("target", "target_ret")]
    early = base.index[base.index < cut - pd.Timedelta(hours=1)]
    pd.testing.assert_frame_equal(base.loc[early, cols], after.loc[early, cols])


def test_split_is_by_time():
    f = features(hourly(minutes(days=80)))
    train, valid, test = split(f)
    assert train.index.max() < valid.index.min() <= valid.index.max() < test.index.min()
