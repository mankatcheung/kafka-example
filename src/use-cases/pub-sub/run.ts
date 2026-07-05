/**
 * USE CASE 1 — Publish / Subscribe (fan-out)
 *
 * One producer publishes news articles to a single topic.
 * Two independent consumer groups each receive EVERY article:
 *   • email-notifier  → sends email alerts
 *   • analytics-service → tracks page-view events
 *
 * Key insight: consumer groups provide independent cursors over the same
 * log, so adding a new subscriber never affects existing ones.
 */
import { waitForKafka, ensureTopics } from "../../kafka-client";
import { runProducer } from "./producer";
import { runConsumers } from "./consumer";

const TOPIC = "news-articles";

async function main(): Promise<void> {
  console.log("\n=== USE CASE 1: Publish / Subscribe ===\n");
  await waitForKafka();
  await ensureTopics([TOPIC]);

  // Consumers must subscribe before the producer sends so they start
  // from the beginning of the topic in this demo.
  const consumersFinished = runConsumers();
  await new Promise((r) => setTimeout(r, 1000)); // let consumers join
  await runProducer();
  await consumersFinished;

  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
