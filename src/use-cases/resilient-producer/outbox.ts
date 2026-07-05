import fs from "fs";
import crypto from "crypto";

export interface OutboxMessage {
  id: string;
  topic: string;
  key: string | null;
  value: string;
  enqueuedAt: string;
}

/**
 * Append-only file-based outbox. Each line is a JSON-serialised OutboxMessage.
 * On successful relay to Kafka the message is removed and the file is rewritten.
 *
 * In production this would typically be a database table written in the same
 * transaction as the business operation (true transactional outbox). A plain
 * file is sufficient for this demo.
 */
export class OutboxStore {
  constructor(private readonly filePath: string) {}

  append(msg: Pick<OutboxMessage, "topic" | "key" | "value">): OutboxMessage {
    const full: OutboxMessage = {
      id: crypto.randomUUID(),
      enqueuedAt: new Date().toISOString(),
      ...msg,
    };
    fs.appendFileSync(this.filePath, JSON.stringify(full) + "\n", "utf8");
    return full;
  }

  readPending(): OutboxMessage[] {
    if (!fs.existsSync(this.filePath)) return [];
    return fs
      .readFileSync(this.filePath, "utf8")
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as OutboxMessage);
  }

  remove(id: string): void {
    const remaining = this.readPending().filter((m) => m.id !== id);
    if (remaining.length === 0) {
      fs.writeFileSync(this.filePath, "", "utf8");
    } else {
      fs.writeFileSync(this.filePath, remaining.map((m) => JSON.stringify(m)).join("\n") + "\n", "utf8");
    }
  }

  clear(): void {
    if (fs.existsSync(this.filePath)) fs.unlinkSync(this.filePath);
  }

  get size(): number {
    return this.readPending().length;
  }
}
