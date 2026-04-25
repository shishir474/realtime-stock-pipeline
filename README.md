# realtime-stock-pipeline

A real-time stock market data pipeline that streams live trade events from Finnhub into Kafka and persists them in ClickHouse for querying.

## Architecture

```
Finnhub WebSocket
      │
      ▼
Ingestor Service (Python asyncio)
      │  key = symbol  →  stable partition per ticker
      ▼
Kafka  (topic: stock_ticks, 10 partitions)
      │
      ▼
ClickHouse Kafka Engine Table   ←  native offset management
      │
      ▼
Materialized View
      │
      ▼
MergeTree Table  (partitioned by symbol + month, 30-day TTL)
```

## Services

| Service | Description | Port |
|---|---|---|
| kafka | Confluent Kafka in KRaft mode (no Zookeeper) | `9094` (host) |
| kafka-ui | Kafka UI for topic/message monitoring | `8080` |
| clickhouse | ClickHouse OLAP database | `8123` (HTTP), `9000` (TCP) |
| ingestor | WebSocket → Kafka producer | — |

## Prerequisites

- Docker + Docker Compose
- Free Finnhub API key — [https://finnhub.io/register](https://finnhub.io/register)

## Setup

**1. Clone the repo**

```bash
git clone https://github.com/<you>/realtime-stock-pipeline.git
cd realtime-stock-pipeline
```

**2. Configure environment**

```bash
cp .env.example .env
```

Edit `.env` and set your Finnhub API key:

```
FINNHUB_API_KEY=your_key_here
SYMBOLS=AAPL,MSFT,GOOGL,AMZN,TSLA,NVDA,META
```

**3. Start the pipeline**

```bash
docker compose up --build -d
```

**4. Verify**

- Kafka UI: [http://localhost:8080](http://localhost:8080) — confirm `stock_ticks` topic exists
- ClickHouse Play: [http://localhost:8123/play](http://localhost:8123/play) — user `default`, password `clickhouse`

## Testing outside market hours

The Finnhub free WebSocket only emits trade events during US market hours (Mon–Fri, 9:30am–4:00pm ET). To test the full pipeline at any time, run the mock producer:

```bash
docker compose run --rm ingestor python mock_producer.py
```

This generates synthetic ticks with a random walk price model and publishes them to Kafka using the same schema as the real ingestor.

## Querying ClickHouse

Open [http://localhost:8123/play](http://localhost:8123/play) and run:

```sql
-- row count
SELECT count() FROM stock_ticks;

-- latest price per symbol
SELECT symbol, argMax(price, ts) AS last_price, max(ts) AS last_tick
FROM stock_ticks
GROUP BY symbol
ORDER BY symbol;

-- 1-minute OHLCV candles for AAPL
SELECT
    toStartOfMinute(ts) AS minute,
    argMin(price, ts)   AS open,
    max(price)          AS high,
    min(price)          AS low,
    argMax(price, ts)   AS close,
    sum(volume)         AS volume
FROM stock_ticks
WHERE symbol = 'AAPL'
GROUP BY minute
ORDER BY minute DESC
LIMIT 20;
```

## Stopping

```bash
# stop containers
docker compose down

# stop and delete all data volumes
docker compose down -v
```

## Key Design Decisions

**Partition key = symbol** — all ticks for a given ticker land in the same Kafka partition, guaranteeing total ordering per symbol without any cross-partition coordination.

**ClickHouse Kafka engine as consumer** — ClickHouse manages Kafka offsets natively via `__consumer_offsets`. No separate consumer application needed.

**Materialized view as the glue** — triggered on every batch the Kafka engine pulls, the materialized view streams rows into the MergeTree table with sub-second latency and zero polling overhead.

**`LowCardinality(String)` for symbol** — dictionary encoding gives ~3-5x compression on a column with few distinct values repeated millions of times.
