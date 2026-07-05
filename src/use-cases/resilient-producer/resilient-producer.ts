import { Kafka, Producer, logLevel } from "kafkajs";
import { OutboxStore, OutboxMessage } from "./outbox";
import { log } from "../../kafka-client";

interface SendOptions {
  topic: string;
  key: string;
  value: string;
}

/**
 * Wraps a KafkaJS producer with a local outbox fallback.
 *
 * Send flow:
 *   1. Try to deliver directly to Kafka.
 *   2. If Kafka is unreachable (after KafkaJS exhausts its retries), write the
 *      message to the outbox file instead — no message is ever dropped.
 *
 * Recovery flow (drainOutbox):
 *   1. Read all pending messages from the outbox in insertion order.
 *   2. For each message, attempt delivery to Kafka.
 *   3. On success, remove the message from the outbox immediately so a crash
 *      mid-drain doesn't re-deliver already-sent messages (at-least-once).
 */
export class ResilientProducer {
  private producer: Producer;

  constructor(
    private readonly kafka: Kafka,
    private readonly outbox: OutboxStore,
  ) {
    this.producer = kafka.producer();
  }

  async connect(): Promise<void> {
    await this.producer.connect();
  }

  async disconnect(): Promise<void> {
    await this.producer.disconnect();
  }

  async send(opts: SendOptions): Promise<"kafka" | "outbox"> {
    try {
      await this.producer.send({
        topic: opts.topic,
        messages: [{ key: opts.key, value: opts.value }],
      });
      return "kafka";
    } catch {
      this.outbox.append({ topic: opts.topic, key: opts.key, value: opts.value });
      return "outbox";
    }
  }

  async drainOutbox(onProgress?: (msg: OutboxMessage, index: number, total: number) => void): Promise<number> {
    const pending = this.outbox.readPending();
    if (pending.length === 0) return 0;

    let sent = 0;
    for (const [i, msg] of pending.entries()) {
      await this.producer.send({
        topic: msg.topic,
        messages: [{ key: msg.key ?? undefined, value: msg.value }],
      });
      this.outbox.remove(msg.id);
      sent++;
      onProgress?.(msg, i + 1, pending.length);
    }
    return sent;
  }
}

/**
 * Build a Kafka client that points at a dead broker to simulate an outage.
 * Short retry window so the demo fails fast without a long wait.
 */
export function makeDownKafka(): Kafka {
  return new Kafka({
    clientId: "kafka-demo-down",
    brokers: ["localhost:9999"],
    logLevel: logLevel.ERROR,
    retry: { retries: 1, initialRetryTime: 150, maxRetryTime: 300 },
  });
}
