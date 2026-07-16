/**
 * USE CASE 7 — Ordered Events (per-partition ordering guarantee)
 *
 * Kafka guarantees that messages with the same key always land on the same
 * partition, and messages within a partition are delivered to consumers in
 * the exact order they were produced.
 *
 * This demo proves that guarantee with a bank-account scenario:
 *   • Three accounts each receive a sequence of transactions (DEPOSIT /
 *     WITHDRAWAL) labelled seq=1…N in the order they were produced.
 *   • A consumer reads them back and confirms that, for every account, the
 *     sequence numbers are strictly monotonically increasing — i.e. Kafka
 *     never re-orders events belonging to the same key.
 *
 * Key insight: message key → deterministic partition assignment.
 * Cross-account ordering is NOT guaranteed (different keys → different
 * partitions), but within a single account the order is ironclad.
 */
import { kafka, waitForKafka, ensureTopics, log, sleep } from "../../kafka-client";

const TOPIC = "account-transactions";
const EVENTS_PER_ACCOUNT = 6;

interface Transaction {
  accountId: string;
  seq: number;
  type: "DEPOSIT" | "WITHDRAWAL";
  amount: number;
  balance: number;
  ts: string;
}

// Build a deterministic sequence of transactions for one account.
function buildTransactions(accountId: string): Transaction[] {
  const txns: Transaction[] = [];
  const ops: Array<{ type: Transaction["type"]; amount: number }> = [
    { type: "DEPOSIT",    amount: 1000 },
    { type: "DEPOSIT",    amount:  500 },
    { type: "WITHDRAWAL", amount:  200 },
    { type: "DEPOSIT",    amount:  750 },
    { type: "WITHDRAWAL", amount:  300 },
    { type: "WITHDRAWAL", amount:  100 },
  ];

  let balance = 0;
  for (let i = 0; i < ops.length; i++) {
    const { type, amount } = ops[i];
    balance = type === "DEPOSIT" ? balance + amount : balance - amount;
    txns.push({
      accountId,
      seq: i + 1,
      type,
      amount,
      balance,
      ts: new Date().toISOString(),
    });
  }
  return txns;
}

// --- Producer: interleave transactions from all accounts ---
async function produceTransactions(accounts: string[]): Promise<void> {
  const producer = kafka.producer();
  await producer.connect();

  const allTxnsByRound: Transaction[][] = Array.from(
    { length: EVENTS_PER_ACCOUNT },
    (_, round) => accounts.map((id) => buildTransactions(id)[round]),
  );

  log("PRODUCER", `Sending ${EVENTS_PER_ACCOUNT} transactions each for accounts: ${accounts.join(", ")}`);
  log("PRODUCER", "(events are interleaved across accounts to show cross-key interleaving)");

  for (const round of allTxnsByRound) {
    for (const txn of round) {
      await producer.send({
        topic: TOPIC,
        messages: [{
          key: txn.accountId,   // same key → same partition → guaranteed order
          value: JSON.stringify(txn),
        }],
      });
      log("PRODUCER", `  ${txn.accountId} seq=${txn.seq} ${txn.type} $${txn.amount} (balance=$${txn.balance})`);
    }
    await sleep(100);
  }

  await producer.disconnect();
}

// --- Consumer: verify per-account ordering ---
async function consumeAndVerify(accounts: string[], totalMessages: number): Promise<void> {
  const consumer = kafka.consumer({ groupId: "order-verifier-" + Date.now() });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  // Track the last sequence number seen per account.
  const lastSeq = new Map<string, number>(accounts.map((id) => [id, 0]));
  const violations: string[] = [];
  let received = 0;

  await new Promise<void>((resolve) => {
    consumer.run({
      eachMessage: async ({ message, partition }) => {
        const txn = JSON.parse(message.value!.toString()) as Transaction;
        if (!lastSeq.has(txn.accountId)) return;

        const prev = lastSeq.get(txn.accountId)!;
        const inOrder = txn.seq === prev + 1;

        log(
          "CONSUMER",
          `  partition=${partition} ${txn.accountId} seq=${txn.seq} ${inOrder ? "✓ in-order" : "✗ OUT OF ORDER"}`,
        );

        if (!inOrder) {
          violations.push(
            `${txn.accountId}: expected seq=${prev + 1}, got seq=${txn.seq}`,
          );
        }

        lastSeq.set(txn.accountId, txn.seq);
        received++;
        if (received === totalMessages) resolve();
      },
    });
  });

  await consumer.disconnect();

  console.log("\n--- Ordering verification ---");
  if (violations.length === 0) {
    console.log("  All events received in the exact order they were produced.");
    console.log("  Kafka's per-partition ordering guarantee holds. ✓");
  } else {
    console.log(`  ${violations.length} ordering violation(s) detected:`);
    violations.forEach((v) => console.log("   ✗", v));
  }

  console.log("\n--- Final balances (derived by replaying in order) ---");
  for (const id of accounts) {
    console.log(`  ${id}: last seq received = ${lastSeq.get(id)}`);
  }
}

async function main(): Promise<void> {
  console.log("\n=== USE CASE 7: Ordered Events ===\n");
  console.log("Demonstrates that Kafka preserves message order within a partition.");
  console.log("Messages with the same key always land on the same partition.\n");

  await waitForKafka();
  await ensureTopics([TOPIC]);

  const accounts = ["ACCT-ALPHA", "ACCT-BETA", "ACCT-GAMMA"];
  const totalMessages = accounts.length * EVENTS_PER_ACCOUNT;

  await produceTransactions(accounts);
  await sleep(500);
  await consumeAndVerify(accounts, totalMessages);

  console.log("\nDone.\n");
}

main().catch((err) => { console.error(err); process.exit(1); });
