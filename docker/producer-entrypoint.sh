#!/bin/sh
# SOURCE=replay (default): real BTC history replayed in real time, shifted to "now",
#                          with 1% duplicates and 2% late trades to exercise the pipeline.
# SOURCE=coinbase:         the live Coinbase market (BTC, ETH, SOL).
set -e
if [ "${SOURCE:-replay}" = "coinbase" ]; then
    exec python -m producer.main --source coinbase --sink kafka --bootstrap "$KAFKA_BOOTSTRAP"
fi
if [ ! -f data/history/btcusd_bitstamp_1min_latest.csv ]; then
    python scripts/get_history.py
fi
exec python -m producer.main --source replay --start "${REPLAY_START:-2026-03-02}" \
    --speed "${REPLAY_SPEED:-1}" --rebase --dup-rate 0.01 --late-rate 0.02 \
    --sink kafka --bootstrap "$KAFKA_BOOTSTRAP"
