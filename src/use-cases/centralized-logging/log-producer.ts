import crypto from "crypto";
import { Producer } from "kafkajs";
import { LogEntry, LogLevel } from "./log-entry";

const TOPIC = "app-logs";

/**
 * Thin wrapper that gives each service a structured logger backed by Kafka.
 * The service name becomes the Kafka message key so all logs from one service
 * land on the same partition — preserving per-service ordering.
 */
export class KafkaLogger {
  constructor(
    private readonly service: string,
    private readonly producer: Producer,
  ) {}

  async log(level: LogLevel, message: string, meta?: Record<string, unknown>): Promise<void> {
    const entry: LogEntry = {
      id: crypto.randomUUID(),
      timestamp: new Date().toISOString(),
      level,
      service: this.service,
      message,
      meta,
    };
    await this.producer.send({
      topic: TOPIC,
      messages: [{ key: this.service, value: JSON.stringify(entry) }],
    });
  }

  debug(msg: string, meta?: Record<string, unknown>) { return this.log("DEBUG", msg, meta); }
  info(msg: string,  meta?: Record<string, unknown>) { return this.log("INFO",  msg, meta); }
  warn(msg: string,  meta?: Record<string, unknown>) { return this.log("WARN",  msg, meta); }
  error(msg: string, meta?: Record<string, unknown>) { return this.log("ERROR", msg, meta); }
  critical(msg: string, meta?: Record<string, unknown>) { return this.log("CRITICAL", msg, meta); }
}
