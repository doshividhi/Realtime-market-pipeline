"""Generate grafana/dashboards/market.json (run after changing panels)."""

import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "market-db"}
BLUE, ORANGE, GREEN, RED = "#257de0", "#f47230", "#008a17", "#ec4647"


def target(sql, fmt="time_series"):
    return [{"datasource": DS, "refId": "A", "rawQuery": True, "editorMode": "code", "format": fmt, "rawSql": sql}]


def panel(pid, title, kind, sql, grid, fmt="time_series", desc="", **extra):
    p = {
        "id": pid,
        "title": title,
        "type": kind,
        "datasource": DS,
        "gridPos": grid,
        "targets": target(sql, fmt),
        "description": desc,
    }
    p.update(extra)
    return p


def stat(pid, title, sql, x, unit="short", desc="", color=BLUE, decimals=0):
    return panel(
        pid,
        title,
        "stat",
        sql,
        {"x": x, "y": 0, "w": 4, "h": 4},
        fmt="table",
        desc=desc,
        options={
            "reduceOptions": {"calcs": ["lastNotNull"]},
            "colorMode": "value",
            "graphMode": "none",
            "textMode": "value",
        },
        fieldConfig={
            "defaults": {"unit": unit, "decimals": decimals, "color": {"mode": "fixed", "fixedColor": color}},
            "overrides": [],
        },
    )


panels = [
    stat(
        1,
        "Last price",
        "select close from bars_1m where symbol = '$symbol' order by bucket desc limit 1",
        0,
        unit="currencyUSD",
        decimals=2,
    ),
    stat(
        2,
        "Trades / min (last 5 min)",
        "select coalesce(sum(trades),0)/5.0 from bars_1m "
        "where symbol='$symbol' and bucket > now() - interval '5 minutes'",
        4,
        decimals=1,
    ),
    stat(
        3,
        "Alerts (24 h)",
        "select count(*) from alerts where bucket > now() - interval '24 hours'",
        8,
        color=ORANGE,
        desc="Price moves of 5+ standard deviations and log-volume spikes (z >= 3.5).",
    ),
    stat(
        4,
        "Pipeline lag (p50, 15 min)",
        "select percentile_cont(0.5) within group (order by ingest_lag_ms) from sink_batches "
        "where query_id='trades' and committed_at > now() - interval '15 minutes'",
        12,
        unit="ms",
        desc="Time from the producer receiving a trade to its minute bar being committed in the database.",
    ),
    stat(
        5,
        "Late trades dropped (1 h)",
        "select coalesce(sum(dropped_late_rows),0) from stream_progress where query_name='trades' "
        "and reported_at > now() - interval '1 hour'",
        16,
        color=ORANGE,
        desc="Trades that arrived after the 2-minute watermark. Counted, not silently lost.",
    ),
    stat(
        6,
        "Bad messages (1 h)",
        "select count(*) from dead_letters where received_at > now() - interval '1 hour'",
        20,
        color=RED,
        desc="Malformed messages sent to the dead_letters table.",
    ),
    panel(
        7,
        "$symbol price (1-minute candles)",
        "candlestick",
        "select bucket as time, open, high, low, close, volume from bars_1m "
        "where symbol='$symbol' and $__timeFilter(bucket) order by 1",
        {"x": 0, "y": 4, "w": 16, "h": 11},
        options={
            "mode": "candles+volume",
            "candleStyle": "candles",
            "colorStrategy": "open-close",
            "colors": {"up": GREEN, "down": RED},
            "includeAllFields": False,
            "legend": {"showLegend": False},
        },
    ),
    panel(
        8,
        "Latest alerts",
        "table",
        "select bucket as time, symbol, kind, severity, round(value::numeric, 1) as score, details::text as details "
        "from alerts order by bucket desc limit 50",
        {"x": 16, "y": 4, "w": 8, "h": 11},
        fmt="table",
    ),
    panel(
        9,
        "Buy vs sell volume per minute",
        "timeseries",
        'select bucket as time, buy_volume as "buy", volume - buy_volume as "sell" from bars_1m '
        "where symbol='$symbol' and $__timeFilter(bucket) order by 1",
        {"x": 0, "y": 15, "w": 12, "h": 8},
        fieldConfig={
            "defaults": {
                "custom": {"drawStyle": "bars", "fillOpacity": 80, "stacking": {"mode": "normal"}, "lineWidth": 0}
            },
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": "buy"},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": GREEN}}],
                },
                {
                    "matcher": {"id": "byName", "options": "sell"},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": RED}}],
                },
            ],
        },
    ),
    panel(
        10,
        "Spark throughput (rows processed per second)",
        "timeseries",
        'select reported_at as time, processed_rows_per_sec as "rows/s" from stream_progress '
        "where query_name='trades' and $__timeFilter(reported_at) and input_rows > 0 order by 1",
        {"x": 12, "y": 15, "w": 6, "h": 8},
        fieldConfig={
            "defaults": {"color": {"mode": "fixed", "fixedColor": BLUE}, "custom": {"lineWidth": 2}},
            "overrides": [],
        },
    ),
    panel(
        11,
        "End-to-end lag per batch",
        "timeseries",
        'select committed_at as time, ingest_lag_ms as "lag" from sink_batches '
        "where query_id='trades' and trades > 0 and $__timeFilter(committed_at) order by 1",
        {"x": 18, "y": 15, "w": 6, "h": 8},
        fieldConfig={
            "defaults": {"unit": "ms", "color": {"mode": "fixed", "fixedColor": ORANGE}, "custom": {"lineWidth": 2}},
            "overrides": [],
        },
    ),
]

dashboard = {
    "uid": "market-pipeline",
    "title": "Real-time market pipeline",
    "tags": ["kafka", "spark", "timescaledb"],
    "timezone": "browser",
    "refresh": "5s",
    "time": {"from": "now-1h", "to": "now"},
    "schemaVersion": 39,
    "templating": {
        "list": [
            {
                "name": "symbol",
                "label": "Symbol",
                "type": "query",
                "datasource": DS,
                "query": "select distinct symbol from bars_1m order by 1",
                "definition": "select distinct symbol from bars_1m order by 1",
                "refresh": 2,
                "current": {"text": "BTC-USD", "value": "BTC-USD"},
            }
        ]
    },
    "panels": panels,
}

out = Path(__file__).resolve().parent.parent / "grafana" / "dashboards" / "market.json"
out.write_text(json.dumps(dashboard, indent=2))
print(f"wrote {out}")
