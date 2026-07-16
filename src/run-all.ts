/**
 * Run all four Kafka use-case demos sequentially.
 * Make sure Kafka is running first: npm run kafka:up
 */
import { spawnSync } from "child_process";
import path from "path";

const demos = [
  "src/use-cases/pub-sub/run.ts",
  "src/use-cases/event-sourcing/run.ts",
  "src/use-cases/stream-processing/run.ts",
  "src/use-cases/dead-letter-queue/run.ts",
  "src/use-cases/resilient-producer/run.ts",
  "src/use-cases/centralized-logging/run.ts",
  "src/use-cases/ordered-events/run.ts",
];

for (const demo of demos) {
  console.log(`\n${"=".repeat(60)}`);
  console.log(`Running: ${demo}`);
  console.log("=".repeat(60));
  const result = spawnSync(
    "npx",
    ["ts-node", path.join(__dirname, "..", demo)],
    {
      stdio: "inherit",
      encoding: "utf8",
    },
  );
  if (result.status !== 0) {
    console.error(`\nDemo failed: ${demo}`);
    process.exit(result.status ?? 1);
  }
}

console.log("\nAll demos complete.\n");
