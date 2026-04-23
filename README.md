# StreamSight 📊

**Real-time event analytics pipeline — Kafka Streams · Scala · Node.js · React**

Ingests user events at high throughput, processes them through a Kafka Streams topology (Scala), performs windowed aggregations and anomaly detection, and serves a live React dashboard via Server-Sent Events.

---

## Quick Start

```bash
git clone https://github.com/shalinpanchal/streamsight
cd streamsight
docker-compose up --build
```

| Service         | URL                        |
|-----------------|----------------------------|
| Frontend        | http://localhost:3001       |
| API             | http://localhost:4001       |
| Kafka           | localhost:9092              |

---

## Send a test event

```bash
curl -X POST http://localhost:4001/events \
  -H "Content-Type: application/json" \
  -d '{"userId":"user-123","eventType":"page_view","properties":{"url":"/dashboard"}}'
```

Watch it appear on the live dashboard instantly via SSE.

---

## Architecture

```
Browser/App
    │  POST /events
    ▼
Node.js API (Producer)
    │  userId = partition key
    ▼
Kafka: raw-events (6 partitions)
    │
    ▼
Scala Kafka Streams Processor
  ├─ Parse + enrich (classifyEvent)
  ├─ 5-min tumbling window count (RocksDB state)
  ├─ Anomaly detection (count > threshold)
    │
    ├──▶ enriched-events
    ├──▶ aggregates
    └──▶ anomalies
         │
Node.js Consumer
  ├─ Persist to PostgreSQL
  ├─ Cache summaries in Redis (60s)
  └─ Broadcast via SSE ──▶ React Dashboard
```

---

## System Requirements

| Tool           | Version  |
|----------------|----------|
| Docker         | 24+      |
| Docker Compose | 2.20+    |
| JDK 17+        | (dev — Scala) |
| sbt 1.9+       | (dev — Scala) |
| Node.js 20+    | (dev — API)   |

---

## Development (without Docker)

```bash
# 1. Start infrastructure
docker-compose up zookeeper kafka kafka-setup postgres redis -d

# 2. Scala processor
cd scala-processor
sbt run

# 3. Node.js API
cd api
npm install
npm run dev    # :4001

# 4. Frontend
cd frontend
npm install
npm run dev    # :3001
```

---

## Project Structure

```
02-streamsight/
├── api/
│   ├── src/index.ts        # Express + Kafka producer/consumer + SSE
│   ├── schema.sql
│   ├── package.json
│   ├── tsconfig.json
│   └── Dockerfile
├── scala-processor/
│   ├── src/main/scala/
│   │   └── EventStreamProcessor.scala   # Kafka Streams topology
│   ├── build.sbt
│   └── Dockerfile
├── frontend/
│   ├── src/App.tsx          # Live SSE dashboard with Recharts
│   └── package.json
└── docker-compose.yml
```

---

## Key Engineering Decisions

**Partition key = userId** — All events from the same user go to the same partition, preserving ordering and making windowed aggregations accurate.

**Kafka Streams + RocksDB** — Stateful windowed aggregation runs in-process. State is backed by a Kafka changelog topic — if the processor restarts it restores from Kafka, not from scratch.

**SSE over WebSockets** — Unidirectional push (server → client) is simpler and more proxy-friendly than bidirectional WS. No polling, persistent connection, heartbeats prevent proxy timeouts.

**Redis cache on analytics** — Summary queries cached 60s. Under high dashboard traffic this prevents thundering-herd DB queries.

---

## API Reference

```
POST /events                  Ingest event → 202 Accepted
GET  /analytics/summary       Event stats (userId, from, to) — Redis-cached
GET  /analytics/anomalies     Recent anomaly alerts
GET  /analytics/live-stats    Event counts last 5 min
GET  /stream                  SSE endpoint for live dashboard
GET  /health                  Health + active SSE client count
```

---

## License
MIT
