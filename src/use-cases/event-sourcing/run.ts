/**
 * USE CASE 2 — Event Sourcing
 *
 * The order lifecycle is modelled as an append-only stream of immutable events.
 * State is never stored directly; it is derived by replaying the event log from
 * the beginning.  This means:
 *   • Full audit trail — every state transition is recorded
 *   • Time travel — replay up to any offset to reconstruct past state
 *   • Easy debugging — event log is the ground truth
 */
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";
import { applyEvent, OrderEvent, OrderState } from "./events";
import crypto from "crypto";

const TOPIC = "order-events";

const ORDER_ID = "ORD-" + Date.now();

function makeEvent(type: OrderEvent["eventType"], payload: Record<string, unknown> = {}): OrderEvent {
  return {
    eventId: crypto.randomUUID(),
    eventType: type,
    orderId: ORDER_ID,
    timestamp: new Date().toISOString(),
    payload,
  };
}

async function publishEvents(): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();

  const events: OrderEvent[] = [
    makeEvent("ORDER_PLACED", { customerId: "CUST-42", items: ["Widget A", "Gadget B"], total: 149.99 }),
    makeEvent("ORDER_CONFIRMED"),
    makeEvent("ORDER_SHIPPED", { address: "123 Main St, Springfield" }),
    makeEvent("ORDER_DELIVERED"),
  ];

  log("PRODUCER", `Publishing ${events.length} order events for ${ORDER_ID}`);
  for (const event of events) {
    await producer.send({ topic: TOPIC, messages: [{ key: ORDER_ID, value: JSON.stringify(event) }] });
    log("PRODUCER", `  → ${event.eventType}`);
    await sleep(200);
  }
  await producer.disconnect();
}

async function replayAndProject(): Promise<void> {
  const consumer = kafka.consumer({ groupId: "order-projector-" + Date.now() });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  let state: OrderState = { orderId: ORDER_ID, status: "UNKNOWN", history: [] };
  let count = 0;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message }) => {
        const event = JSON.parse(message.value!.toString()) as OrderEvent;
        if (event.orderId !== ORDER_ID) return;
        state = applyEvent(state, event);
        count++;
        log("PROJECTOR", `  Applied event #${count}: ${event.eventType} → status="${state.status}"`);
        if (count === 4) resolve();
      },
    });
  });

  await consumer.disconnect();

  console.log("\n--- Final projected order state ---");
  console.log(JSON.stringify(state, null, 2));
  console.log("\n--- Event history (audit trail) ---");
  state.history.forEach((h) => console.log(" ", h));
}

async function main(): Promise<void> {
  console.log("\n=== USE CASE 2: Event Sourcing ===\n");
  await waitForKafka();
  await ensureTopics([TOPIC]);
  await publishEvents();
  await sleep(500);
  await replayAndProject();
  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
