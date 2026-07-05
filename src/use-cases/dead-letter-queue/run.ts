/**
 * USE CASE 4 — Dead Letter Queue (DLQ)
 *
 * A payment processor consumes payment events.  Messages that fail
 * validation or processing are routed to a dedicated DLQ topic with error
 * metadata attached, so they can be inspected, fixed, and replayed — no
 * messages are ever silently dropped.
 *
 * Pattern: main-topic → consumer → (on error) → dead-letter-topic
 */
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";

const MAIN_TOPIC = "payments";
const DLQ_TOPIC = "payments.dlq";

interface PaymentEvent {
  paymentId: string;
  amount: number;
  currency: string;
  customerId: string;
}

interface DlqEnvelope {
  originalTopic: string;
  originalMessage: string;
  error: string;
  failedAt: string;
  attemptNumber: number;
}

// --- Validation & processing logic ---
function validatePayment(p: PaymentEvent): void {
  if (p.amount <= 0) throw new Error(`Invalid amount: ${p.amount}`);
  if (!["USD", "EUR", "GBP"].includes(p.currency)) throw new Error(`Unsupported currency: ${p.currency}`);
  if (!p.customerId) throw new Error("Missing customerId");
}

function processPayment(p: PaymentEvent): void {
  if (p.paymentId === "PAY-003") throw new Error("Payment gateway timeout (transient)");
  log("PROCESSOR", `  ✓ Processed payment ${p.paymentId} — ${p.currency} ${p.amount}`);
}

async function getDlqEndOffset(): Promise<number> {
  const admin = kafka.admin();
  await admin.connect();
  const offsets = await admin.fetchTopicOffsets(DLQ_TOPIC);
  await admin.disconnect();
  return parseInt(offsets[0]?.high ?? "0", 10);
}

// --- Producer ---
async function publishPayments(): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();

  const payments: PaymentEvent[] = [
    { paymentId: "PAY-001", amount: 99.99, currency: "USD", customerId: "CUST-1" },
    { paymentId: "PAY-002", amount: -5,    currency: "USD", customerId: "CUST-2" }, // bad amount
    { paymentId: "PAY-003", amount: 200,   currency: "EUR", customerId: "CUST-3" }, // transient failure
    { paymentId: "PAY-004", amount: 50,    currency: "BTC", customerId: "CUST-4" }, // bad currency
    { paymentId: "PAY-005", amount: 350,   currency: "GBP", customerId: "CUST-5" },
    { paymentId: "PAY-006", amount: 75,    currency: "USD", customerId: "" },        // missing customerId
  ];

  log("PRODUCER", `Publishing ${payments.length} payment events`);
  for (const p of payments) {
    await producer.send({ topic: MAIN_TOPIC, messages: [{ key: p.paymentId, value: JSON.stringify(p) }] });
    log("PRODUCER", `  Sent ${p.paymentId}`);
  }
  await producer.disconnect();
}

// --- Consumer with DLQ routing; returns the DLQ start offset for this run ---
async function consumeWithDlq(dlqStartOffset: number): Promise<number> {
  const consumer = kafka.consumer({ groupId: "payment-processor-" + Date.now() });
  const dlqProducer = kafka.producer();
  await consumer.connect();
  await dlqProducer.connect();
  await consumer.subscribe({ topic: MAIN_TOPIC, fromBeginning: true });

  let processed = 0;
  let dlqCount = 0;
  const total = 6;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message }) => {
        const raw = message.value!.toString();
        let payment: PaymentEvent;

        try {
          payment = JSON.parse(raw) as PaymentEvent;
          validatePayment(payment);
          processPayment(payment);
        } catch (err) {
          const envelope: DlqEnvelope = {
            originalTopic: MAIN_TOPIC,
            originalMessage: raw,
            error: (err as Error).message,
            failedAt: new Date().toISOString(),
            attemptNumber: 1,
          };
          await dlqProducer.send({
            topic: DLQ_TOPIC,
            messages: [{ key: message.key?.toString(), value: JSON.stringify(envelope) }],
          });
          log("DLQ     ", `  ✗ Routed to DLQ: ${(err as Error).message}`);
          dlqCount++;
        }

        processed++;
        if (processed === total) resolve();
      },
    });
  });

  await consumer.disconnect();
  await dlqProducer.disconnect();
  return dlqStartOffset + dlqCount; // = new end offset
}

// --- DLQ inspector: reads only the messages written in this run ---
async function inspectDlq(startOffset: number, endOffset: number): Promise<void> {
  const count = endOffset - startOffset;
  console.log(`\n--- Dead Letter Queue contents (offsets ${startOffset}–${endOffset - 1}) ---`);

  if (count === 0) {
    console.log("  (no new DLQ messages this run)");
    return;
  }

  const consumer = kafka.consumer({ groupId: "dlq-inspector-" + Date.now() });
  await consumer.connect();
  await consumer.subscribe({ topic: DLQ_TOPIC, fromBeginning: true });

  // Seek to the exact offset where this run's failures begin
  consumer.on(consumer.events.GROUP_JOIN, () => {
    consumer.seek({ topic: DLQ_TOPIC, partition: 0, offset: String(startOffset) });
  });

  const msgs: DlqEnvelope[] = [];

  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("DLQ inspector timed out")), 10_000);

    consumer.run({
      eachMessage: async ({ message }) => {
        const env = JSON.parse(message.value!.toString()) as DlqEnvelope;
        msgs.push(env);
        const paymentId = (JSON.parse(env.originalMessage) as PaymentEvent).paymentId;
        console.log(`  paymentId=${paymentId}  error="${env.error}"`);
        if (msgs.length === count) {
          clearTimeout(timeout);
          resolve();
        }
      },
    });
  });

  await consumer.disconnect();
  console.log(`\n  ${msgs.length} message(s) in DLQ — ready for manual inspection / replay.`);
}

async function main(): Promise<void> {
  console.log("\n=== USE CASE 4: Dead Letter Queue ===\n");
  await waitForKafka();
  await ensureTopics([MAIN_TOPIC, DLQ_TOPIC]);

  const dlqStartOffset = await getDlqEndOffset();
  await publishPayments();
  await sleep(500);
  const dlqEndOffset = await consumeWithDlq(dlqStartOffset);
  await sleep(500);
  await inspectDlq(dlqStartOffset, dlqEndOffset);
  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
