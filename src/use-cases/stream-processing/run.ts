/**
 * USE CASE 3 — Stream Processing (tumbling-window aggregation)
 *
 * A sensor emits temperature readings every 500 ms.  A stream processor
 * groups readings into 3-second tumbling windows and computes per-window
 * statistics (min, max, average) — without ever storing all readings in
 * memory at once.
 *
 * Real-world analogue: IoT telemetry, financial tick aggregation, metrics
 * roll-ups, clickstream analytics.
 */
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";

const INPUT_TOPIC = "sensor-readings";
const OUTPUT_TOPIC = "sensor-aggregates";
const WINDOW_MS = 3000;
const READING_COUNT = 20;

interface SensorReading {
  sensorId: string;
  temperature: number;
  ts: number;
}

interface WindowAggregate {
  sensorId: string;
  windowStart: number;
  windowEnd: number;
  count: number;
  min: number;
  max: number;
  avg: number;
}

// --- Producer: emit sensor readings ---
async function emitReadings(): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();
  log("SENSOR  ", `Emitting ${READING_COUNT} readings (one every 500 ms)`);

  for (let i = 0; i < READING_COUNT; i++) {
    const reading: SensorReading = {
      sensorId: "SENSOR-1",
      temperature: +(18 + Math.random() * 7).toFixed(2),
      ts: Date.now(),
    };
    await producer.send({
      topic: INPUT_TOPIC,
      messages: [{ key: reading.sensorId, value: JSON.stringify(reading) }],
    });
    log("SENSOR  ", `  temp=${reading.temperature}°C`);
    await sleep(500);
  }
  await producer.disconnect();
}

// --- Stream processor: tumbling-window aggregation ---
async function processStream(): Promise<void> {
  const consumer = kafka.consumer({ groupId: "stream-processor" });
  const producer = kafka.producer();
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: true });

  // windowKey → accumulated readings
  const windows = new Map<number, SensorReading[]>();

  function windowKey(ts: number): number {
    return Math.floor(ts / WINDOW_MS) * WINDOW_MS;
  }

  async function flushWindow(key: number): Promise<void> {
    const readings = windows.get(key);
    if (!readings || readings.length === 0) return;
    windows.delete(key);

    const temps = readings.map((r) => r.temperature);
    const agg: WindowAggregate = {
      sensorId: readings[0].sensorId,
      windowStart: key,
      windowEnd: key + WINDOW_MS,
      count: temps.length,
      min: Math.min(...temps),
      max: Math.max(...temps),
      avg: +(temps.reduce((a, b) => a + b, 0) / temps.length).toFixed(2),
    };

    await producer.send({
      topic: OUTPUT_TOPIC,
      messages: [{ value: JSON.stringify(agg) }],
    });
    log("PROCESSOR", `  Window [${new Date(agg.windowStart).toISOString()}] count=${agg.count} min=${agg.min} max=${agg.max} avg=${agg.avg}`);
  }

  let processed = 0;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message }) => {
        const reading = JSON.parse(message.value!.toString()) as SensorReading;
        const key = windowKey(reading.ts);

        if (!windows.has(key)) {
          // Close any older windows before starting a new one
          for (const [k] of windows) {
            if (k < key) await flushWindow(k);
          }
          windows.set(key, []);
        }
        windows.get(key)!.push(reading);
        processed++;
        if (processed === READING_COUNT) resolve();
      },
    });
  });

  // Flush remaining windows
  for (const [k] of windows) await flushWindow(k);

  await consumer.disconnect();
  await producer.disconnect();
}

async function main(): Promise<void> {
  console.log("\n=== USE CASE 3: Stream Processing (tumbling windows) ===\n");
  await waitForKafka();
  await ensureTopics([INPUT_TOPIC, OUTPUT_TOPIC]);

  // Run producer and processor concurrently
  await Promise.all([emitReadings(), processStream()]);
  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
