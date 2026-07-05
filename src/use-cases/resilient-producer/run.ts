/**
 * USE CASE 5 — Resilient Producer / Transactional Outbox
 *
 * Problem: if Kafka is down when the producer tries to send, messages are lost.
 *
 * Solution — two layers of protection:
 *
 *   Layer 1 – KafkaJS built-in retries
 *     Configured via `retry` in the Kafka constructor. Handles brief transient
 *     failures (network blip, broker rolling restart). KafkaJS retries with
 *     exponential backoff before surfacing an error.
 *
 *   Layer 2 – Local outbox (this demo)
 *     When retries are exhausted the message is written to a local file instead
 *     of being dropped. An outbox relay reads the file and republishes to Kafka
 *     once the broker is reachable again — preserving insertion order and
 *     guaranteeing at-least-once delivery.
 *
 * Demo phases:
 *   Phase 1 – Kafka is DOWN  → 5 order messages saved to outbox file
 *   Phase 2 – Kafka is UP    → outbox relay drains all 5 messages to Kafka
 *   Phase 3 – Verify         → consumer confirms all 5 arrive in order
 */
import path from "path";
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";
import { OutboxStore } from "./outbox";
import { ResilientProducer, makeDownKafka } from "./resilient-producer";

const TOPIC = "orders";
const OUTBOX_FILE = path.join(__dirname, "outbox.jsonl");

interface Order {
  orderId: string;
  product: string;
  quantity: number;
  amount: number;
}

const ORDERS: Order[] = [
  { orderId: "ORD-001", product: "Laptop",     quantity: 1, amount: 1299.99 },
  { orderId: "ORD-002", product: "Mouse",      quantity: 2, amount: 49.98 },
  { orderId: "ORD-003", product: "Keyboard",   quantity: 1, amount: 89.99 },
  { orderId: "ORD-004", product: "Monitor",    quantity: 2, amount: 699.98 },
  { orderId: "ORD-005", product: "Headphones", quantity: 1, amount: 199.99 },
];

// ─── Phase 1: Kafka is DOWN ──────────────────────────────────────────────────

async function phase1KafkaDown(outbox: OutboxStore): Promise<void> {
  console.log("─── Phase 1: Kafka is DOWN ───────────────────────────────────\n");

  const downProducer = new ResilientProducer(makeDownKafka(), outbox);
  // connect() itself may fail with a dead broker — that's fine, send() handles it
  try { await downProducer.connect(); } catch { /* broker unreachable */ }

  for (const order of ORDERS) {
    const destination = await downProducer.send({
      topic: TOPIC,
      key: order.orderId,
      value: JSON.stringify(order),
    });

    if (destination === "kafka") {
      log("PRODUCER", `  ✓ ${order.orderId} → Kafka`);
    } else {
      log("PRODUCER", `  ✗ ${order.orderId} → Kafka unreachable — saved to outbox`);
    }
  }

  try { await downProducer.disconnect(); } catch { /* ignore */ }

  console.log(`\nOutbox file: ${OUTBOX_FILE}`);
  console.log(`Buffered messages: ${outbox.size}\n`);
  console.log("Outbox contents:");
  for (const msg of outbox.readPending()) {
    const order = JSON.parse(msg.value) as Order;
    console.log(`  [${msg.enqueuedAt}] ${order.orderId} — ${order.product} $${order.amount}`);
  }
}

// ─── Phase 2: Kafka is back UP — drain outbox ────────────────────────────────

async function phase2DrainOutbox(outbox: OutboxStore): Promise<void> {
  console.log("\n─── Phase 2: Kafka is back UP — draining outbox ─────────────\n");

  const relay = new ResilientProducer(kafka, outbox);
  await relay.connect();

  const sent = await relay.drainOutbox((msg, i, total) => {
    const order = JSON.parse(msg.value) as Order;
    log("RELAY   ", `  ✓ [${i}/${total}] ${order.orderId} delivered to Kafka (was enqueued ${msg.enqueuedAt})`);
  });

  await relay.disconnect();
  console.log(`\nOutbox drained. ${sent} message(s) delivered. Remaining in outbox: ${outbox.size}`);
}

// ─── Phase 3: Verify messages reached Kafka ──────────────────────────────────

async function phase3Verify(): Promise<void> {
  console.log("\n─── Phase 3: Verifying messages reached Kafka ────────────────\n");

  const consumer = kafka.consumer({ groupId: "order-verifier-" + Date.now() });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  const received: Order[] = [];

  await new Promise<void>((resolve) => {
    const timeout = setTimeout(resolve, 6000);
    consumer.run({
      eachMessage: async ({ message }) => {
        const order = JSON.parse(message.value!.toString()) as Order;
        received.push(order);
        log("CONSUMER", `  ✓ Received ${order.orderId} — ${order.product}`);
        if (received.length === ORDERS.length) {
          clearTimeout(timeout);
          resolve();
        }
      },
    });
  });

  await consumer.disconnect();
  console.log(`\nVerified: ${received.length}/${ORDERS.length} messages present in Kafka.`);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  console.log("\n=== USE CASE 5: Resilient Producer / Outbox Pattern ===\n");

  await waitForKafka();
  await ensureTopics([TOPIC]);

  const outbox = new OutboxStore(OUTBOX_FILE);
  outbox.clear(); // start fresh for each demo run

  await phase1KafkaDown(outbox);
  await sleep(500);
  await phase2DrainOutbox(outbox);
  await sleep(500);
  await phase3Verify();

  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
