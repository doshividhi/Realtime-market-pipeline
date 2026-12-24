"""Next-hour volatility models, from the simplest baseline to an LSTM.

All predict y = log(RV of the next hour). Each is trained on 2025 and, where it has
settings to tune, tuned on Jan-Feb 2026.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import torch
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import LinearRegression
from torch import nn

HAR = ["lrv_1h", "lrv_24h", "lrv_168h"]
FULL = [
    "lrv_1h", "lrv_4h", "lrv_24h", "lrv_168h", "ret_1h", "neg_ret_1h", "lvol_1h", "lvol_24h",
    "hour_sin1", "hour_cos1", "hour_sin2", "hour_cos2", "weekend",
]  # fmt: skip
SEQ_FEATURES = ["lrv_1h", "ret_1h", "lvol_1h", "hour_sin1", "hour_cos1", "weekend"]


class Persistence:
    """Next hour will be like this hour."""

    name = "Persistence (last hour)"

    def fit(self, train, valid=None):
        return self

    def predict(self, df):
        return df["lrv_1h"].to_numpy()


class EWMA:
    """Exponentially weighted average of past hourly variance (RiskMetrics-style).
    The decay is tuned on the validation months."""

    name = "EWMA"

    def fit(self, train, valid):
        full = pd.concat([train, valid])
        best = None
        for lam in (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95):
            pred = self._run(full, lam).loc[valid.index]
            err = np.mean((pred - valid["target"]) ** 2)
            if best is None or err < best[0]:
                best = (err, lam)
        self.lam = best[1]
        return self

    def _run(self, df, lam):
        var = np.exp(2 * df["lrv_1h"])
        return 0.5 * np.log(var.ewm(alpha=1 - lam, adjust=False).mean())

    def predict(self, df):
        return self._run(df, self.lam).to_numpy()


class Linear:
    def __init__(self, cols, name):
        self.cols, self.name = cols, name

    def fit(self, train, valid=None):
        self.m = LinearRegression().fit(train[self.cols], train["target"])
        return self

    def predict(self, df):
        return self.m.predict(df[self.cols])


class Boosting:
    name = "Gradient boosting (all features)"

    def fit(self, train, valid=None):
        self.m = HistGradientBoostingRegressor(
            max_iter=400, learning_rate=0.03, max_leaf_nodes=15, l2_regularization=1.0, random_state=0
        ).fit(train[FULL], train["target"])
        return self

    def predict(self, df):
        return self.m.predict(df[FULL])


class _Net(nn.Module):
    def __init__(self, n_in, hidden=32):
        super().__init__()
        self.lstm = nn.LSTM(n_in, hidden, batch_first=True)
        self.head = nn.Sequential(nn.Linear(hidden + len(FULL), 32), nn.ReLU(), nn.Linear(32, 1))

    def forward(self, seq, now):
        _, (h, _) = self.lstm(seq)
        return self.head(torch.cat([h[-1], now], dim=1)).squeeze(1)


class SingleLSTM:
    """An LSTM reads the last 48 hours as a sequence; its summary is combined with the
    same hand-made features the other models get. Trained with early stopping on the
    validation months; the best epoch's weights are kept."""

    name = "LSTM (single run)"
    LOOKBACK = 48

    def __init__(self, epochs=40, seed=0):
        self.epochs, self.seed = epochs, seed

    def _arrays(self, df):
        seq = ((df[SEQ_FEATURES] - self.mu_s) / self.sd_s).to_numpy(np.float32)
        now = ((df[FULL] - self.mu_f) / self.sd_f).to_numpy(np.float32)
        idx = np.arange(self.LOOKBACK - 1, len(df))
        # a window is only valid if its 48 hours are consecutive
        t = ((df.index - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(hours=1)).to_numpy()
        ok = (t[idx] - t[idx - self.LOOKBACK + 1]) == self.LOOKBACK - 1
        idx = idx[ok]
        windows = np.stack([seq[i - self.LOOKBACK + 1 : i + 1] for i in idx])
        return torch.from_numpy(windows), torch.from_numpy(now[idx]), idx

    def fit(self, train, valid):
        torch.manual_seed(self.seed)
        torch.set_num_threads(2)
        self.mu_s, self.sd_s = train[SEQ_FEATURES].mean(), train[SEQ_FEATURES].std()
        self.mu_f, self.sd_f = train[FULL].mean(), train[FULL].std()
        self.y_mu, self.y_sd = train["target"].mean(), train["target"].std()
        xs, xn, idx = self._arrays(train)
        y = torch.tensor(((train["target"].to_numpy()[idx] - self.y_mu) / self.y_sd), dtype=torch.float32)
        vs, vn, vidx = self._arrays(valid)
        vy = torch.tensor(((valid["target"].to_numpy()[vidx] - self.y_mu) / self.y_sd), dtype=torch.float32)

        self.net = _Net(len(SEQ_FEATURES))
        opt = torch.optim.Adam(self.net.parameters(), lr=1e-3, weight_decay=1e-4)
        best, best_state, patience = np.inf, None, 0
        self.history = []
        for _ in range(self.epochs):
            self.net.train()
            perm = torch.randperm(len(y))
            for b in range(0, len(y), 128):
                i = perm[b : b + 128]
                opt.zero_grad()
                loss = nn.functional.mse_loss(self.net(xs[i], xn[i]), y[i])
                loss.backward()
                nn.utils.clip_grad_norm_(self.net.parameters(), 1.0)
                opt.step()
            self.net.eval()
            with torch.no_grad():
                v = nn.functional.mse_loss(self.net(vs, vn), vy).item()
            self.history.append(v)
            if v < best - 1e-4:
                best, best_state, patience = v, {k: t.clone() for k, t in self.net.state_dict().items()}, 0
            else:
                patience += 1
                if patience >= 6:
                    break
        self.net.load_state_dict(best_state)
        self.best_epoch = int(np.argmin(self.history)) + 1
        return self

    def predict(self, df):
        """Predictions for rows that have a full 48-hour history (NaN for the rest)."""
        xs, xn, idx = self._arrays(df)
        self.net.eval()
        with torch.no_grad():
            p = self.net(xs, xn).numpy() * self.y_sd + self.y_mu
        out = np.full(len(df), np.nan)
        out[idx] = p
        return out


class LSTMModel:
    """Average of 3 LSTMs trained from different random starts, so the result doesn't
    hinge on one lucky (or unlucky) initialisation."""

    name = "LSTM (48-hour sequence + features)"

    def __init__(self, seeds=(0, 1, 2)):
        self.members = [SingleLSTM(seed=s) for s in seeds]

    def fit(self, train, valid):
        for m in self.members:
            m.fit(train, valid)
        self.best_epoch = [m.best_epoch for m in self.members]
        return self

    def predict(self, df):
        return np.mean([m.predict(df) for m in self.members], axis=0)


def all_models():
    return [
        Persistence(),
        EWMA(),
        Linear(HAR, "HAR (1h, 1d, 1w)"),
        Linear(FULL, "HAR + clock + flow"),
        Boosting(),
        LSTMModel(),
    ]
