"""
Ingestor service
----------------
Connects to the Finnhub real-time trades WebSocket, receives raw tick events,
and produces them to a Kafka topic keyed by symbol so that every event for the
same ticker always lands in the same partition (total ordering per symbol).

Message schema (JSON):
  {
    "symbol":           "AAPL",
    "price":            182.34,
    "volume":           120.0,
    "trade_conditions": ["1"],   // exchange-specific condition codes
    "timestamp_ms":     1714000000000
  }

Finnhub free-tier WebSocket:  wss://ws.finnhub.io?token=<API_KEY>
Docs: https://finnhub.io/docs/api/websocket-trades
"""

import asyncio
import json
import logging
import os
import signal
import sys

from confluent_kafka import Producer
import websockets
import websockets.exceptions

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("ingestor")

# ── Config from environment ────────────────────────────────────────────────────
FINNHUB_API_KEY: str = os.environ["FINNHUB_API_KEY"]
FINNHUB_WS_URL: str = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"

KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC: str = os.environ.get("KAFKA_TOPIC", "stock_ticks")
SYMBOLS: list[str] = os.environ.get("SYMBOLS", "AAPL,MSFT,GOOGL,AMZN,TSLA").split(",")

# ── Kafka producer ─────────────────────────────────────────────────────────────
# linger + batching gives better throughput without noticeable latency cost for
# a tick pipeline where a small delay (5 ms) is acceptable.
producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "linger.ms": 5,
        "batch.num.messages": 1000,
        "compression.type": "snappy",
        "acks": "1",                 # leader ack is enough for market data
        "retries": 5,
        "retry.backoff.ms": 200,
    }
)


def delivery_report(err, msg) -> None:
    """Called once per message after the broker acknowledges (or rejects) it."""
    if err:
        logger.error(
            "Delivery failed  key=%s  err=%s",
            msg.key().decode() if msg.key() else "-",
            err,
        )
    else:
        logger.debug(
            "Delivered  key=%-8s  topic=%s  partition=%d  offset=%d",
            msg.key().decode() if msg.key() else "-",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


# ── WebSocket logic ────────────────────────────────────────────────────────────

async def subscribe(ws) -> None:
    """Send subscribe frames for every configured symbol."""
    for symbol in SYMBOLS:
        await ws.send(json.dumps({"type": "subscribe", "symbol": symbol.strip()}))
        logger.info("Subscribed to %s", symbol.strip())


async def process_stream(ws) -> None:
    """Read messages from the WebSocket and forward tick events to Kafka."""
    async for raw in ws:
        event = json.loads(raw)

        # Finnhub also sends {"type": "ping"} keepalives – skip non-trade events.
        if event.get("type") != "trade":
            continue

        ticks = event.get("data", [])
        for tick in ticks:
            payload = json.dumps(
                {
                    "symbol":           tick["s"],
                    "price":            tick["p"],
                    "volume":           tick["v"],
                    "trade_conditions": tick.get("c", []),
                    "timestamp_ms":     tick["t"],
                }
            ).encode()

            producer.produce(
                topic=KAFKA_TOPIC,
                # Partition key = symbol name.
                # Kafka hashes this key to a partition so all ticks for "AAPL"
                # always land on the same partition → total order per symbol.
                key=tick["s"].encode(),
                value=payload,
                callback=delivery_report,
            )

        # Trigger delivery callbacks without blocking the event loop.
        producer.poll(0)

        if ticks:
            logger.info("Forwarded %d tick(s) to Kafka", len(ticks))


async def run() -> None:
    """Connect, subscribe, stream – with exponential-backoff reconnect."""
    backoff = 1
    while True:
        try:
            async with websockets.connect(
                FINNHUB_WS_URL,
                ping_interval=20,
                ping_timeout=10,
                open_timeout=15,
            ) as ws:
                logger.info("WebSocket connected to Finnhub")
                backoff = 1
                await subscribe(ws)
                await process_stream(ws)

        except websockets.exceptions.ConnectionClosed as exc:
            logger.warning("Connection closed (%s). Reconnecting in %ds…", exc, backoff)
        except OSError as exc:
            logger.error("Network error (%s). Reconnecting in %ds…", exc, backoff)
        except Exception as exc:  # noqa: BLE001
            logger.exception("Unexpected error. Reconnecting in %ds… err=%s", backoff, exc)

        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)  # cap at 60 s


def _handle_shutdown(sig, frame) -> None:
    logger.info("Caught signal %s – flushing producer and exiting", sig)
    producer.flush(timeout=10)
    sys.exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)
    asyncio.run(run())
