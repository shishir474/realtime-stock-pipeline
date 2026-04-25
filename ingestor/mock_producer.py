"""
Mock producer — simulates Finnhub trade events for pipeline testing.
Publishes fake ticks to Kafka using the exact same schema as the real ingestor
so the ClickHouse Kafka engine + materialized view work identically.

Usage (from project root):
    docker compose run --rm ingestor python mock_producer.py
"""

import json
import os
import random
import signal
import sys
import time

from confluent_kafka import Producer

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "stock_ticks")
SYMBOLS = os.environ.get("SYMBOLS", "AAPL,MSFT,GOOGL,AMZN,TSLA,NVDA,META").split(",")

# Seed prices — random walk will drift from here
PRICES: dict[str, float] = {
    "AAPL": 189.50, "MSFT": 415.20, "GOOGL": 175.80,
    "AMZN": 185.60, "TSLA": 172.40, "NVDA": 875.30, "META": 505.10,
}
# Fill in any symbol not in the seed dict
for s in SYMBOLS:
    if s not in PRICES:
        PRICES[s] = round(random.uniform(50, 500), 2)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "linger.ms": 5,
})


def delivery_report(err, msg):
    if err:
        print(f"[ERROR] delivery failed: {err}", flush=True)


def next_price(symbol: str) -> float:
    """Small random walk — ±0.05 % per tick."""
    change = PRICES[symbol] * random.uniform(-0.0005, 0.0005)
    PRICES[symbol] = round(PRICES[symbol] + change, 4)
    return PRICES[symbol]


def publish_tick(symbol: str):
    tick = {
        "symbol":           symbol,
        "price":            next_price(symbol),
        "volume":           round(random.uniform(1, 500), 2),
        "trade_conditions": [random.choice(["1", "2", "12", "14", "41"])],
        "timestamp_ms":     int(time.time() * 1000),
    }
    producer.produce(
        topic=KAFKA_TOPIC,
        key=symbol.encode(),
        value=json.dumps(tick).encode(),
        callback=delivery_report,
    )
    return tick


def handle_shutdown(sig, frame):
    print("\nFlushing producer…", flush=True)
    producer.flush(timeout=10)
    sys.exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    print(f"Publishing mock ticks → topic={KAFKA_TOPIC}  symbols={SYMBOLS}", flush=True)
    print("Press Ctrl+C to stop.\n", flush=True)

    batch = 0
    while True:
        # Pick 1-3 random symbols per batch (mimics real bursts)
        for symbol in random.sample(SYMBOLS, k=random.randint(1, min(3, len(SYMBOLS)))):
            tick = publish_tick(symbol)
            print(
                f"  {tick['symbol']:<6}  price={tick['price']:>10.4f}"
                f"  vol={tick['volume']:>7.2f}  ts={tick['timestamp_ms']}",
                flush=True,
            )
        producer.poll(0)
        batch += 1
        time.sleep(0.5)   # 2 batches/sec — easy to follow in the logs
