"""Train every model on 2025, evaluate on Mar-Dec 2026, write results and charts.

    python -m forecasting.evaluate

Outputs reports/forecast_results.json and reports/*.png
"""

from __future__ import annotations

import json
import time
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, roc_auc_score

from producer.sources import load_history

from .data import features, hourly, split
from .models import FULL, all_models

ROOT = Path(__file__).resolve().parent.parent
REPORTS = ROOT / "reports"
HISTORY = ROOT / "data" / "history" / "btcusd_bitstamp_1min_latest.csv"


def metrics(y: np.ndarray, pred: np.ndarray, resid_var: float) -> dict:
    """RMSE and MAE on log volatility, R² against the test mean, and QLIKE on variance.

    QLIKE is the standard loss for volatility forecasts: it punishes under-predicting
    risk more than over-predicting it. Predictions are in logs, so they're bias-corrected
    by half the training residual variance before converting back to variance.
    """
    err = pred - y
    true_var = np.exp(2 * y)
    pred_var = np.exp(2 * pred + 2 * resid_var)
    ratio = true_var / pred_var
    return {
        "rmse": round(float(np.sqrt(np.mean(err**2))), 4),
        "mae": round(float(np.mean(np.abs(err))), 4),
        "r2": round(float(1 - np.sum(err**2) / np.sum((y - y.mean()) ** 2)), 4),
        "qlike": round(float(np.mean(ratio - np.log(ratio) - 1)), 4),
    }


def direction_test(train: pd.DataFrame, test: pd.DataFrame) -> dict:
    """Can the same features predict whether the next hour goes up or down?"""
    y_tr, y_te = (train["target_ret"] > 0).astype(int), (test["target_ret"] > 0).astype(int)
    out = {"test_up_share": round(float(y_te.mean()), 4)}
    for name, model in [
        ("logistic", LogisticRegression(max_iter=1000)),
        ("boosting", HistGradientBoostingClassifier(max_iter=300, learning_rate=0.03, random_state=0)),
    ]:
        model.fit(train[FULL], y_tr)
        p = model.predict_proba(test[FULL])[:, 1]
        out[name] = {
            "accuracy": round(float(accuracy_score(y_te, p > 0.5)), 4),
            "roc_auc": round(float(roc_auc_score(y_te, p)), 4),
        }
    return out


def main() -> None:
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    REPORTS.mkdir(exist_ok=True)
    minutes = load_history(HISTORY)
    f = features(hourly(minutes))
    train, valid, test = split(f)

    preds, info = {}, {}
    for model in all_models():
        t = time.perf_counter()
        model.fit(train, valid)
        p = pd.Series(model.predict(f), index=f.index)  # full history, so sequences have context
        resid_var = float(np.nanvar((p.loc[train.index] - train["target"]).dropna()))
        preds[model.name] = (p.loc[test.index], resid_var)
        info[model.name] = {"seconds_to_train": round(time.perf_counter() - t, 1)}
        if hasattr(model, "lam"):
            info[model.name]["tuned_decay"] = model.lam
        if hasattr(model, "best_epoch"):
            info[model.name]["best_epoch"] = model.best_epoch
        print(f"trained {model.name} in {info[model.name]['seconds_to_train']}s")

    # Score every model on exactly the same hours.
    common = test.index
    for p, _ in preds.values():
        common = common[~np.isnan(p.loc[common].to_numpy())]
    y = test.loc[common, "target"].to_numpy()
    results = {name: {**metrics(y, p.loc[common].to_numpy(), rv), **info[name]} for name, (p, rv) in preds.items()}
    base = results["Persistence (last hour)"]["rmse"]
    for r in results.values():
        r["rmse_vs_persistence_pct"] = round(100 * (1 - r["rmse"] / base), 1)

    summary = {
        "data": {
            "source": "Bitstamp BTC/USD 1-minute candles",
            "minutes": int(len(minutes)),
            "hours": int(len(f)),
            "train": [str(train.index.min().date()), str(train.index.max().date()), len(train)],
            "valid": [str(valid.index.min().date()), str(valid.index.max().date()), len(valid)],
            "test": [str(test.index.min().date()), str(test.index.max().date()), len(common)],
        },
        "volatility_next_hour": results,
        "direction_next_hour": direction_test(pd.concat([train, valid]), test),
    }
    (REPORTS / "forecast_results.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))
    charts(results, test.loc[common], {k: v[0].loc[common] for k, v in preds.items()})


def charts(results: dict, test: pd.DataFrame, preds: dict) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink, ink2, grid = "#191919", "#666666", "#e7e7e7"
    blue, gray = "#257de0", "#9a9a9a"
    plt.rcParams.update(
        {
            "font.size": 11,
            "axes.edgecolor": "#c2c2c2",
            "axes.labelcolor": ink2,
            "xtick.color": ink2,
            "ytick.color": ink2,
            "axes.titlecolor": ink,
            "axes.titleweight": "bold",
            "axes.titlelocation": "left",
        }
    )

    # 1) Error vs the persistence baseline: one bar per model, best at the top.
    names = sorted(results, key=lambda n: results[n]["rmse_vs_persistence_pct"])
    vals = [results[n]["rmse_vs_persistence_pct"] for n in names]
    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
    bars = ax.barh(names, vals, color=[gray if v == 0 else blue for v in vals], height=0.6)
    for b, v in zip(bars, vals, strict=True):
        ax.text(b.get_width() + 0.3, b.get_y() + b.get_height() / 2, f"{v:.1f}%", va="center", color=ink)
    fig.suptitle(
        "How much each model beats 'same as last hour'  (test: Mar–Dec 2026)",
        x=0.02,
        ha="left",
        fontweight="bold",
        color=ink,
    )
    ax.set_xlabel("Lower forecast error (RMSE) than persistence, %")
    ax.grid(axis="x", color=grid)
    ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.set_xlim(0, max(vals) * 1.18)
    fig.tight_layout()
    fig.savefig(REPORTS / "volatility_models.png")
    plt.close(fig)

    # 2) Two weeks of forecasts vs what happened (annualised % volatility is easier to read).
    best = max(results, key=lambda n: results[n]["rmse_vs_persistence_pct"])
    window = test.index[(test.index >= "2026-10-01") & (test.index < "2026-10-15")]
    to_pct = lambda lv: np.exp(lv) * np.sqrt(24 * 365) * 100  # noqa: E731
    fig, ax = plt.subplots(figsize=(10, 3.6), dpi=150)
    ax.plot(window, to_pct(test.loc[window, "target"]), color=gray, lw=1, label="Actual")
    ax.plot(window, to_pct(preds[best].loc[window]), color=blue, lw=2, label=f"{best} forecast")
    ax.set_title("Next-hour BTC volatility: forecast vs actual, 1–14 Oct 2026")
    ax.set_ylabel("Annualised volatility, %")
    ax.grid(axis="y", color=grid)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.legend(frameon=False, loc="upper left", ncols=2)
    fig.tight_layout()
    fig.savefig(REPORTS / "volatility_forecast.png")
    plt.close(fig)


if __name__ == "__main__":
    main()
