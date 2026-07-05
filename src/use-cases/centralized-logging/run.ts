/**
 * USE CASE 6 — Centralized Logging
 *
 * Three microservices emit structured log entries to a single Kafka topic.
 * Two independent consumer groups process the same stream for different purposes:
 *
 *   • log-storage  — persists every log line to a local file (simulates
 *                    writing to Elasticsearch, S3, or a SIEM)
 *   • log-alerter  — watches for ERROR / CRITICAL entries and fires alerts
 *                    in real time, independently of storage
 *
 * Why Kafka beats writing logs directly to a file or a log server:
 *   • Any number of consumers can tap the same stream with zero coordination
 *   • Logs survive a storage-consumer crash — just replay from the saved offset
 *   • High-volume services can burst-write; consumers drain at their own pace
 *   • You can replay the full log history to feed a new analytics system
 */
import fs from "fs";
import path from "path";
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";
import { KafkaLogger } from "./log-producer";
import { LogEntry, LogLevel, LOG_LEVEL_RANK, formatLog } from "./log-entry";

const TOPIC = "app-logs";
const LOG_FILE = path.join(__dirname, "stored-logs.txt");
const ALERT_THRESHOLD: LogLevel = "ERROR";
const TOTAL_LOG_LINES = 18;

// ─── Service simulators ───────────────────────────────────────────────────────

async function runServices(totalLines: number): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();

  const api  = new KafkaLogger("service-api",  producer);
  const auth = new KafkaLogger("service-auth", producer);
  const db   = new KafkaLogger("service-db",   producer);

  // Simulate realistic interleaved log traffic from three services
  const emissions = [
    () => api.info("Server started",                    { port: 3000 }),
    () => auth.info("Auth module initialised"),
    () => db.info("Connected to PostgreSQL",            { host: "db:5432" }),
    () => api.debug("GET /api/users",                   { userId: "u-42", latencyMs: 12 }),
    () => auth.info("Login successful",                 { userId: "u-42" }),
    () => api.debug("GET /api/orders",                  { userId: "u-42", latencyMs: 18 }),
    () => db.warn("Slow query detected",                { queryMs: 320, table: "orders" }),
    () => api.info("POST /api/orders",                  { orderId: "ORD-099" }),
    () => auth.warn("Failed login attempt",             { ip: "10.0.0.99", attempts: 3 }),
    () => db.error("Connection pool exhausted",         { maxConnections: 20 }),
    () => api.error("Unhandled exception in /checkout", { errorCode: "ERR_TIMEOUT" }),
    () => auth.critical("Brute-force attack detected",  { ip: "10.0.0.99", attempts: 50 }),
    () => db.info("Connection pool recovered"),
    () => api.warn("High memory usage",                 { heapUsedMb: 980 }),
    () => api.error("Downstream service unavailable",   { service: "payment-gateway" }),
    () => auth.info("Session revoked for security",     { userId: "u-42" }),
    () => db.warn("Replica lag increasing",             { lagSeconds: 12 }),
    () => api.info("Graceful shutdown initiated"),
  ];

  log("SERVICES", `Emitting ${totalLines} log entries from 3 services`);
  for (const emit of emissions) {
    await emit();
    await sleep(120);
  }

  await producer.disconnect();
}

// ─── Consumer 1: Log Storage ──────────────────────────────────────────────────

async function runLogStorage(expectedCount: number): Promise<void> {
  const consumer = kafka.consumer({ groupId: "log-storage" });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  fs.writeFileSync(LOG_FILE, "", "utf8"); // reset for this run
  let stored = 0;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message }) => {
        const entry = JSON.parse(message.value!.toString()) as LogEntry;
        const line = formatLog(entry) + "\n";
        fs.appendFileSync(LOG_FILE, line, "utf8");
        stored++;
        if (stored === expectedCount) resolve();
      },
    });
  });

  await consumer.disconnect();
  log("STORAGE ", `Stored ${stored} log lines → ${LOG_FILE}`);
}

// ─── Consumer 2: Real-time Alerter ───────────────────────────────────────────

async function runLogAlerter(expectedCount: number): Promise<void> {
  const consumer = kafka.consumer({ groupId: "log-alerter" });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  let processed = 0;
  let alerts = 0;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message }) => {
        const entry = JSON.parse(message.value!.toString()) as LogEntry;
        processed++;

        if (LOG_LEVEL_RANK[entry.level] >= LOG_LEVEL_RANK[ALERT_THRESHOLD]) {
          alerts++;
          log("ALERTER ", `  🚨 [${entry.level}] ${entry.service}: ${entry.message}`);
        }

        if (processed === expectedCount) resolve();
      },
    });
  });

  await consumer.disconnect();
  log("ALERTER ", `Processed ${processed} entries, fired ${alerts} alert(s)`);
}

// ─── Log Replay ───────────────────────────────────────────────────────────────

async function replayLogsFrom(targetService: string, minLevel: LogLevel): Promise<void> {
  console.log(`\n─── Replay: ${targetService} logs at ${minLevel}+ ─────────────────────\n`);

  const consumer = kafka.consumer({ groupId: "log-replay-" + Date.now() });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  // Seek to beginning (fromBeginning: true) and filter in-stream.
  // In production you would seek to a specific offset or timestamp.
  const matches: LogEntry[] = [];
  let processed = 0;

  await new Promise<void>((resolve) => {
    const timeout = setTimeout(resolve, 4000);
    consumer.run({
      eachMessage: async ({ message }) => {
        const entry = JSON.parse(message.value!.toString()) as LogEntry;
        processed++;
        if (
          entry.service === targetService &&
          LOG_LEVEL_RANK[entry.level] >= LOG_LEVEL_RANK[minLevel]
        ) {
          matches.push(entry);
          console.log(" ", formatLog(entry));
        }
        if (processed === TOTAL_LOG_LINES) { clearTimeout(timeout); resolve(); }
      },
    });
  });

  await consumer.disconnect();
  console.log(`\nFound ${matches.length} matching log entries.`);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  console.log("\n=== USE CASE 6: Centralized Logging ===\n");
  await waitForKafka();
  await ensureTopics([TOPIC]);

  // Run services (producer) and both consumers concurrently
  await Promise.all([
    runServices(TOTAL_LOG_LINES),
    runLogStorage(TOTAL_LOG_LINES),
    runLogAlerter(TOTAL_LOG_LINES),
  ]);

  // Show stored log file contents
  console.log("\n─── Stored log file contents ─────────────────────────────────\n");
  console.log(fs.readFileSync(LOG_FILE, "utf8"));

  // Demonstrate replay: pull only ERROR+ logs from the API service
  await replayLogsFrom("service-api", "ERROR");

  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
