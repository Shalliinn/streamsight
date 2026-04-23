import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import { Kafka, Producer, Consumer, EachMessagePayload } from 'kafkajs';
import { Pool } from 'pg';
import { createClient } from 'redis';
import { v4 as uuidv4 } from 'uuid';

const app = express();
app.use(express.json());
app.use(cors());

// ─── Kafka Setup ──────────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: 'streamsight-api',
  brokers: [(process.env.KAFKA_BROKER || 'localhost:9092')],
  retry: { retries: 5, initialRetryTime: 300 },
});

const producer: Producer = kafka.producer();
const enrichedConsumer: Consumer = kafka.consumer({ groupId: 'api-enriched-consumer' });
const anomalyConsumer: Consumer  = kafka.consumer({ groupId: 'api-anomaly-consumer' });

// ─── PostgreSQL ───────────────────────────────────────────────────────────────
const pool = new Pool({ connectionString: process.env.DATABASE_URL });

// ─── Redis ────────────────────────────────────────────────────────────────────
const redis = createClient({ url: process.env.REDIS_URL || 'redis://localhost:6379' });

// ─── SSE clients map ──────────────────────────────────────────────────────────
const sseClients = new Map<string, express.Response>();

// ─── Routes ───────────────────────────────────────────────────────────────────

/**
 * POST /events — ingest a user event, publish to Kafka.
 * Fire-and-forget for low latency. Returns 202 Accepted immediately.
 */
app.post('/events', async (req, res) => {
  try {
    const event = {
      eventId:   uuidv4(),
      userId:    req.body.userId    || 'anonymous',
      eventType: req.body.eventType || 'unknown',
      properties: req.body.properties || {},
      timestamp:  Date.now(),
      sessionId:  req.body.sessionId || uuidv4(),
      ipAddress:  req.ip,
    };

    await producer.send({
      topic: 'raw-events',
      messages: [{
        key:   event.userId,          // partition key — same user → same partition
        value: JSON.stringify(event),
        headers: { source: 'api', version: '1' },
      }],
    });

    res.status(202).json({ eventId: event.eventId, status: 'accepted' });
  } catch (err) {
    console.error('Failed to publish event', err);
    res.status(500).json({ error: 'Failed to ingest event' });
  }
});

/**
 * GET /analytics/summary — aggregated event stats (Redis-cached 60s).
 */
app.get('/analytics/summary', async (req, res) => {
  const { userId, from, to } = req.query as Record<string, string>;
  const cacheKey = `summary:${userId}:${from}:${to}`;

  const cached = await redis.get(cacheKey);
  if (cached) return res.json(JSON.parse(cached));

  const result = await pool.query(
    `SELECT
       event_type,
       COUNT(*) AS total,
       COUNT(DISTINCT user_id) AS unique_users,
       DATE_TRUNC('hour', occurred_at) AS hour
     FROM events
     WHERE
       ($1::text IS NULL OR user_id = $1)
       AND occurred_at BETWEEN
         COALESCE($2::timestamptz, NOW() - INTERVAL '24h')
         AND COALESCE($3::timestamptz, NOW())
     GROUP BY event_type, DATE_TRUNC('hour', occurred_at)
     ORDER BY hour DESC`,
    [userId || null, from || null, to || null]
  );

  await redis.setEx(cacheKey, 60, JSON.stringify(result.rows));
  res.json(result.rows);
});

/**
 * GET /analytics/anomalies — recent anomaly alerts from PostgreSQL.
 */
app.get('/analytics/anomalies', async (_req, res) => {
  const result = await pool.query(
    `SELECT * FROM anomaly_alerts ORDER BY detected_at DESC LIMIT 50`
  );
  res.json(result.rows);
});

/**
 * GET /analytics/live-stats — current event counts per type (last 5 min).
 */
app.get('/analytics/live-stats', async (_req, res) => {
  const result = await pool.query(
    `SELECT event_type, COUNT(*) AS count
     FROM events
     WHERE occurred_at > NOW() - INTERVAL '5 minutes'
     GROUP BY event_type
     ORDER BY count DESC`
  );
  res.json(result.rows);
});

/**
 * GET /stream — Server-Sent Events for the live React dashboard.
 * Client connects once; server pushes events as they arrive.
 */
app.get('/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  const clientId = uuidv4();
  sseClients.set(clientId, res);

  // Heartbeat every 30s to survive proxy timeouts
  const heartbeat = setInterval(() => res.write(':heartbeat\n\n'), 30_000);

  req.on('close', () => {
    clearInterval(heartbeat);
    sseClients.delete(clientId);
  });
});

function broadcast(event: string, data: object): void {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients.forEach((client) => client.write(payload));
}

// ─── Kafka Consumers ──────────────────────────────────────────────────────────

async function startConsumers(): Promise<void> {
  await enrichedConsumer.connect();
  await enrichedConsumer.subscribe({ topic: 'enriched-events', fromBeginning: false });

  await enrichedConsumer.run({
    eachMessage: async ({ message }: EachMessagePayload) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString());

      await pool.query(
        `INSERT INTO events
           (event_id, user_id, event_type, category, properties, session_id, occurred_at, processed_at)
         VALUES ($1, $2, $3, $4, $5, $6,
           to_timestamp($7::bigint / 1000.0),
           to_timestamp($8::bigint / 1000.0))
         ON CONFLICT (event_id) DO NOTHING`,
        [event.eventId, event.userId, event.eventType, event.category,
         JSON.stringify(event.properties), event.sessionId,
         event.timestamp, event.processedAt]
      );

      broadcast('event', {
        type:     event.eventType,
        category: event.category,
        userId:   event.userId,
        ts:       event.timestamp,
      });
    },
  });

  await anomalyConsumer.connect();
  await anomalyConsumer.subscribe({ topic: 'anomalies', fromBeginning: false });

  await anomalyConsumer.run({
    eachMessage: async ({ message }: EachMessagePayload) => {
      if (!message.value) return;
      const alert = JSON.parse(message.value.toString());

      await pool.query(
        `INSERT INTO anomaly_alerts
           (user_id, event_type, count, window_start, window_end, severity, detected_at)
         VALUES ($1, $2, $3,
           to_timestamp($4::bigint/1000.0),
           to_timestamp($5::bigint/1000.0),
           $6, NOW())`,
        [alert.userId, alert.eventType, alert.count,
         alert.windowStart, alert.windowEnd, alert.severity]
      );

      broadcast('anomaly', alert);
    },
  });
}

// ─── Health check ─────────────────────────────────────────────────────────────
app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ status: 'ok', clients: sseClients.size });
  } catch {
    res.status(500).json({ status: 'degraded' });
  }
});

// ─── Startup ──────────────────────────────────────────────────────────────────
async function start(): Promise<void> {
  await redis.connect();
  await producer.connect();
  await startConsumers();

  const PORT = process.env.PORT || 4001;
  app.listen(PORT, () => console.log(`StreamSight API on :${PORT}`));
}

start().catch((err) => { console.error(err); process.exit(1); });
