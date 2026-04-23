import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.kstream._
import org.apache.kafka.common.serialization.Serdes
import io.circe._
import io.circe.parser._
import io.circe.generic.auto._
import io.circe.syntax._
import java.util.Properties
import java.time.Duration
import org.slf4j.LoggerFactory

/**
 * StreamSight Kafka Streams processor.
 *
 * Topology:
 *   raw-events → parse + enrich → enriched-events
 *                              → 5-min windowed count → aggregates
 *                              → anomaly detection   → anomalies
 *
 * State is kept in an embedded RocksDB store (Kafka Streams default).
 * The changelog topic provides fault tolerance: if this process restarts
 * it restores state from Kafka rather than reprocessing all events.
 */
object EventStreamProcessor extends App {
  val logger = LoggerFactory.getLogger(getClass)

  // ─── Data models ─────────────────────────────────────────────────────────

  case class RawEvent(
    eventId:    String,
    userId:     String,
    eventType:  String,
    properties: Map[String, String],
    timestamp:  Long,
    sessionId:  String,
    ipAddress:  String
  )

  case class EnrichedEvent(
    eventId:     String,
    userId:      String,
    eventType:   String,
    properties:  Map[String, String],
    timestamp:   Long,
    sessionId:   String,
    processedAt: Long,
    category:    String
  )

  case class AnomalyAlert(
    userId:      String,
    eventType:   String,
    count:       Long,
    windowStart: Long,
    windowEnd:   Long,
    threshold:   Long,
    severity:    String
  )

  // ─── Event classification ─────────────────────────────────────────────────

  def classifyEvent(eventType: String): String = eventType match {
    case t if t.startsWith("page_")     => "navigation"
    case t if t.startsWith("click_")    => "interaction"
    case t if t.startsWith("purchase_") => "conversion"
    case t if t.startsWith("error_")    => "error"
    case t if t.startsWith("search_")   => "search"
    case _                              => "other"
  }

  // ─── Kafka Streams config ─────────────────────────────────────────────────

  val props = new Properties()
  props.put(StreamsConfig.APPLICATION_ID_CONFIG,            "streamsight-processor")
  props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
    sys.env.getOrElse("KAFKA_BROKERS", "localhost:9092"))
  props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,   Serdes.String.getClass)
  props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String.getClass)
  props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG,        "1000")
  props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG,        "2")

  val ANOMALY_THRESHOLD = sys.env.get("ANOMALY_THRESHOLD").map(_.toLong).getOrElse(100L)
  val WINDOW_MINUTES    = 5L

  // ─── Topology ─────────────────────────────────────────────────────────────

  val builder = new StreamsBuilder()

  // Step 1: Consume and parse raw events
  val rawStream: KStream[String, String] = builder.stream[String, String]("raw-events")

  val parsedStream: KStream[String, EnrichedEvent] = rawStream
    .filter((_, v) => v != null && v.nonEmpty)
    .mapValues { value =>
      decode[RawEvent](value) match {
        case Right(event) =>
          Some(EnrichedEvent(
            eventId     = event.eventId,
            userId      = event.userId,
            eventType   = event.eventType,
            properties  = event.properties,
            timestamp   = event.timestamp,
            sessionId   = event.sessionId,
            processedAt = System.currentTimeMillis(),
            category    = classifyEvent(event.eventType)
          ))
        case Left(err) =>
          logger.warn(s"Parse failed: $err")
          None
      }
    }
    .filter((_, opt) => opt.isDefined)
    .mapValues(_.get)

  // Step 2: Publish enriched events downstream
  parsedStream
    .mapValues(e => e.asJson.noSpaces)
    .to("enriched-events")

  // Step 3: 5-minute windowed count per userId:eventType
  val windowDuration = Duration.ofMinutes(WINDOW_MINUTES)

  val windowedCounts = parsedStream
    .map((_, event) => KeyValue.pair(s"${event.userId}:${event.eventType}", event))
    .groupByKey()
    .windowedBy(TimeWindows.ofSizeWithNoGrace(windowDuration))
    .count()

  // Publish aggregate counts
  windowedCounts
    .toStream()
    .mapValues { count =>
      s"""{"count":$count,"windowMs":${windowDuration.toMillis}}"""
    }
    .to("aggregates")

  // Step 4: Anomaly detection — alert when count exceeds threshold
  windowedCounts
    .toStream()
    .filter((_, count) => count > ANOMALY_THRESHOLD)
    .map { (windowedKey, count) =>
      val parts    = windowedKey.key().split(":", 2)
      val userId   = if (parts.length == 2) parts(0) else "unknown"
      val evtType  = if (parts.length == 2) parts(1) else "unknown"
      val window   = windowedKey.window()
      val alert = AnomalyAlert(
        userId      = userId,
        eventType   = evtType,
        count       = count,
        windowStart = window.start(),
        windowEnd   = window.end(),
        threshold   = ANOMALY_THRESHOLD,
        severity    = if (count > ANOMALY_THRESHOLD * 3) "critical" else "warning"
      )
      KeyValue.pair(userId, alert.asJson.noSpaces)
    }
    .to("anomalies")

  // ─── Start ────────────────────────────────────────────────────────────────

  val streams = new KafkaStreams(builder.build(), props)

  streams.setUncaughtExceptionHandler { (thread, throwable) =>
    logger.error(s"Uncaught exception in ${thread.getName}", throwable)
  }

  sys.addShutdownHook {
    logger.info("Shutting down StreamSight processor...")
    streams.close(Duration.ofSeconds(10))
  }

  streams.start()
  logger.info(s"StreamSight processor started. Anomaly threshold: $ANOMALY_THRESHOLD")
}
