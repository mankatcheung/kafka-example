import { Kafka, logLevel } from "kafkajs";

// All three brokers are listed so KafkaJS can bootstrap from any one of them.
// If one broker is temporarily down the client still connects via the others.
export const BROKERS = ["localhost:9092", "localhost:9094", "localhost:9096"];

export const kafka = new Kafka({
  clientId: "kafka-demo",
  brokers: BROKERS,
  logLevel: logLevel.WARN,
});

export async function waitForKafka(retries = 15, delayMs = 2000): Promise<void> {
  const admin = kafka.admin();
  for (let i = 1; i <= retries; i++) {
    try {
      await admin.connect();
      // Verify all brokers are reachable by fetching cluster metadata
      const cluster = await admin.describeCluster();
      if (cluster.brokers.length < 3) throw new Error("Not all brokers are up yet");
      await admin.disconnect();
      console.log(`  Kafka cluster ready — ${cluster.brokers.length} brokers online`);
      return;
    } catch (err) {
      if (i === retries) throw new Error(`Kafka cluster not ready: ${(err as Error).message}`);
      console.log(`  Waiting for Kafka cluster… (attempt ${i}/${retries})`);
      await sleep(delayMs);
    }
  }
}

export interface TopicOptions {
  numPartitions?: number;
  replicationFactor?: number;
}

export async function ensureTopics(topics: string[], opts: TopicOptions = {}): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();

  // createTopics is idempotent — it silently skips topics that already exist.
  // waitForLeaders can race on a fresh cluster, so we retry until it succeeds.
  for (let attempt = 1; attempt <= 5; attempt++) {
    try {
      await admin.createTopics({
        waitForLeaders: true,
        topics: topics.map((topic) => ({
          topic,
          numPartitions: opts.numPartitions ?? 3,
          replicationFactor: opts.replicationFactor ?? 3,
        })),
      });
      break;
    } catch {
      if (attempt === 5) throw new Error(`ensureTopics failed after 5 attempts`);
      await sleep(1000);
    }
  }

  await admin.disconnect();
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function log(label: string, msg: string): void {
  console.log(`[${label}] ${msg}`);
}
