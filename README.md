# Real-Time Market Pipeline

![CI](https://github.com/doshividhi/Realtime-market-pipeline/actions/workflows/ci.yml/badge.svg)

A streaming data pipeline for crypto trades, plus volatility forecasting on **1,031,263 real
BTC/USD minutes**.

Trades stream from the **live Coinbase feed**, or from a replay of real Bitstamp history, into
**Kafka**. **Spark Structured Streaming** removes duplicates, enforces a watermark for late data,
builds 1-minute OHLCV bars **exactly once** into **TimescaleDB**, archives trades to **Parquet**
and raises market-surveillance alerts. **Grafana** shows the market and the pipeline's own
health live. A separate study compares six models, including an **LSTM**, for forecasting
next-hour volatility.

```mermaid
flowchart LR
    CB[Coinbase WebSocket<br/>live trades] --> P
    BS[(Real BTC history<br/>1-min Bitstamp)] -->|replay + injected duplicates<br/>& late trades| P
    P[Producer<br/>idempotent, keyed by symbol] --> K[(Kafka<br/>topic: trades)]
    K --> S[Spark Structured Streaming<br/>parse · watermark · dedupe]
    S -->|exactly-once batches| DB[(TimescaleDB<br/>1-min bars · alerts · metrics)]
    S --> L[(Parquet archive)]
    S -->|bad messages| DL[(dead_letters)]
    DB --> G[Grafana live dashboard]
    BS --> F[Forecasting study<br/>EWMA · HAR · boosting · LSTM]
```

## Results (all measured, all reproducible)

**The pipeline is correct under a messy network.** I replayed 3 real days (94,976 trades) with
**942 duplicates and 1,862 late trades** injected on purpose. **All 4,320 minute bars matched the
original candles exactly**: open, high, low, close and volume.

**Late data is handled the way a watermark should.** With live-like small batches, **86 of 96 late
trades (90%) still landed in the right minute**. The 10 that arrived more than ~2 minutes late were
dropped **and counted** (`stream_progress.dropped_late_rows`), never lost silently. 99.7% of volume
was captured.

**Throughput:** about **5,500 trades/second** through Spark into Postgres, on a 2-core machine
(196,129 trades, a full real week, in 10 micro-batches).

**Alerts calibrated on real data, not guessed.** A naive "8× the median volume" rule fired
**144 times a day** on 18 months of real BTC minutes. The final rules (5σ price moves, log-volume
z ≥ 3.5) fire about **1–2 times a day** on average, more in turbulent weeks (5 a day during the
volatile March 2026 test week).

**Forecasting: volatility is predictable, direction isn't.** I trained on 2025, tuned on Jan–Feb 2026,
and tested on **7,154 hours from Mar–Dec 2026** that no model saw.

| Next-hour volatility model | RMSE (log RV) | R² | QLIKE | vs. "same as last hour" |
|---|---:|---:|---:|---:|
| Persistence (last hour) | 0.396 | 0.62 | 0.440 | baseline |
| EWMA (decay tuned) | 0.383 | 0.65 | 0.402 | 3.3% better |
| HAR (1 h, 1 day, 1 week) | 0.365 | 0.68 | 0.361 | 7.9% better |
| HAR + time of day + flow | 0.348 | 0.71 | 0.334 | 12.1% better |
| Gradient boosting | 0.339 | 0.72 | 0.319 | 14.6% better |
| **LSTM** (48-hour sequence + features, 3-seed average) | **0.325** | **0.74** | **0.294** | **17.9% better** |

Predicting whether the next hour goes **up or down**, the same features score 49–52% accuracy
(ROC-AUC 0.50–0.51), a coin flip. That's the honest result, and the reason this project forecasts
**risk** rather than price.

![Model comparison](reports/volatility_models.png)
![Forecast vs actual](reports/volatility_forecast.png)

## How it works

| Layer | Tools | What it does |
|---|---|---|
| Ingest | **Python**, `websockets`, `confluent-kafka` | Live Coinbase `matches` feed with reconnect/backoff, or a replay of real candles as trades. Idempotent producer (`acks=all`), keyed by symbol so each coin stays in order |
| Messaging | **Apache Kafka 4** (KRaft, no ZooKeeper) | Topic `trades`, 3 partitions, 7-day retention |
| Processing | **Spark Structured Streaming 4.3** | Schema-checked parsing, dead letters, 2-minute watermark, `dropDuplicatesWithinWatermark`, 1-minute OHLCV + VWAP + buy volume |
| Storage | **TimescaleDB** (Postgres), **Parquet** | Bars in a hypertable; raw trades archived by symbol and date |
| Monitoring | **Grafana** (provisioned as code) | Candles, buy/sell volume, alerts, throughput, end-to-end lag, late and bad messages |
| ML | **PyTorch** LSTM, **scikit-learn** | Next-hour realized volatility with honest time-based evaluation |
| Ops | **Docker Compose**, **GitHub Actions**, **pytest** | One-command startup. CI runs Spark end to end on Postgres and builds every image |

### Design decisions

**Exactly once, not "probably once".** Spark delivers each micro-batch *at least* once: after a
crash it reruns the last one. Each batch is written to Postgres in **one transaction together with
its batch ID** in `sink_batches`. A retried batch finds its ID and is skipped, so volume is never
double-counted. A test retries a batch on purpose to prove it.

**Bars are built by merging, so they're real-time.** Spark can't chain "remove duplicates" and
"windowed aggregation" in update mode. So Spark removes duplicates, aggregates each batch into
partial bars, and the database merges them: highs/lows by max/min, volume added, and open/close
taken from the earliest/latest trade time. A minute shows up within seconds and is corrected if a
late trade arrives.

**Late data has a clear rule.** The watermark trails the newest trade by 2 minutes. Spark checks
late trades against the *previous* batch's watermark, so the real grace period is 2 minutes plus
one batch. Anything later is dropped and counted. I found that by testing it, not from the docs.

**Bad messages don't stop the stream.** Malformed JSON, missing fields, negative prices and bad
timestamps go to `dead_letters` with a reason.

**Testing without a live market.** The replay rebuilds each real 1-minute candle as individual
trades that start at the open, touch the high and low, end at the close, and add up to the real
volume. That's what makes the "every bar matches the candle" check possible.

**No look-ahead in forecasting.** Features at hour *t* use only data up to *t*. A test changes the
future prices and checks that past features don't move. Splits are by time, never random.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) (free for personal and
education use).

```bash
git clone https://github.com/doshividhi/Realtime-market-pipeline
cd Realtime-market-pipeline
docker compose up --build                   # real-history replay in real time, shifted to "now"
SOURCE=coinbase docker compose up --build   # or: the live Coinbase market (BTC, ETH, SOL)
```

- **Grafana:** http://localhost:3000 (no login). Bars appear within a minute.
- **Spark UI:** http://localhost:4040
- The first start downloads about 58 MB of history (replay mode) and Spark's Kafka connector.

**Without Docker** (Python 3.12, Java 17+, a Postgres database):

```bash
pip install -r requirements-dev.txt
python scripts/get_history.py
python -m producer.main --source replay --start 2026-03-02 --end 2026-03-03 --speed 0 \
       --dup-rate 0.01 --late-rate 0.02 --sink files --out-dir data/incoming
python -m streaming.job --source files --input-dir data/incoming --available-now \
       --pg-dsn postgresql://USER:PASS@localhost:5432/DB
python -m forecasting.evaluate      # about 1 minute: writes reports/
```

## Tests

```bash
pytest -q    # 23 tests. The Spark end-to-end tests need TEST_PG_DSN and Java
```

The end-to-end test runs real Spark on three batches with known content: a resent trade, a late
trade inside the watermark, one far outside it, and a malformed message. It checks every bar, the
dropped-late counter, the dead letters, a retried batch, and a restart from the checkpoint. CI runs
it against Postgres and also builds every Docker image.

## Project layout

```
producer/      sources (Coinbase, replay), chaos injection, Kafka/file sinks, CLI
streaming/     Spark job, transforms, exactly-once Postgres sink, alert rules
forecasting/   hourly features, six models, evaluation and charts
db/init.sql    tables + TimescaleDB hypertable
grafana/       datasource + dashboard, provisioned automatically
reports/       forecasting results (JSON) and charts
tests/         unit tests + Spark/Postgres end-to-end test
```

## Data

- Historical BTC/USD 1-minute candles from Bitstamp, Jan 2025 to Dec 2026, via
  [ff137/bitstamp-btcusd-minute-data](https://github.com/ff137/bitstamp-btcusd-minute-data) (MIT).
- Live trades from Coinbase's public market-data WebSocket (no account needed).

This is an engineering and research project, not trading advice.

## Author

**Vidhi Hemal Doshi** · MS Information Systems, California State University, Long Beach
[LinkedIn](https://www.linkedin.com/in/vidhi-doshi2003/) · [GitHub](https://github.com/doshividhi)
