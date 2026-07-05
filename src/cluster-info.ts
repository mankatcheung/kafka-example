/**
 * Print a full picture of the Kafka cluster:
 *   - Broker list and which one is the active KRaft controller
 *   - For every topic: partition count, replication factor, leader per partition,
 *     in-sync replicas (ISR), and which partitions are under-replicated
 *
 * Run any time with:  npm run cluster:info
 */
import { kafka, waitForKafka } from "./kafka-client";

async function main(): Promise<void> {
  await waitForKafka();

  const admin = kafka.admin();
  await admin.connect();

  // ── Cluster overview ──────────────────────────────────────────────────────
  const cluster = await admin.describeCluster();
  console.log("\n╔══════════════════════════════════════════════════════════╗");
  console.log("║                  Kafka Cluster Topology                 ║");
  console.log("╚══════════════════════════════════════════════════════════╝\n");
  console.log(`Cluster ID : ${cluster.clusterId}`);
  console.log(`Controller : broker ${cluster.controller}\n`);
  console.log("Brokers:");
  for (const b of cluster.brokers.sort((a, b) => a.nodeId - b.nodeId)) {
    const role = b.nodeId === cluster.controller ? " ← active controller" : "";
    console.log(`  broker-${b.nodeId}  ${b.host}:${b.port}${role}`);
  }

  // ── Topic / partition detail ──────────────────────────────────────────────
  const metadata = await admin.fetchTopicMetadata();
  const userTopics = metadata.topics.filter((t) => !t.name.startsWith("__"));

  if (userTopics.length === 0) {
    console.log("\nNo user topics yet — run a demo first.\n");
  } else {
    console.log(`\nTopics (${userTopics.length}):\n`);
    for (const topic of userTopics.sort((a, b) => a.name.localeCompare(b.name))) {
      const rf = topic.partitions[0]?.replicas.length ?? 0;
      const underReplicated = topic.partitions.filter(
        (p) => p.isr.length < p.replicas.length,
      );
      console.log(`  ┌─ ${topic.name}`);
      console.log(`  │  partitions=${topic.partitions.length}  replication-factor=${rf}`);
      if (underReplicated.length > 0) {
        console.log(`  │  ⚠ under-replicated partitions: ${underReplicated.map((p) => p.partitionId).join(", ")}`);
      }
      for (const p of topic.partitions.sort((a, b) => a.partitionId - b.partitionId)) {
        const isr = p.isr.sort((a, b) => a - b).join(", ");
        const replicas = p.replicas.sort((a, b) => a - b).join(", ");
        console.log(`  │  partition ${p.partitionId}: leader=broker-${p.leader}  replicas=[${replicas}]  isr=[${isr}]`);
      }
      console.log("  └");
    }
  }

  // ── Consumer groups ───────────────────────────────────────────────────────
  const { groups } = await admin.listGroups();
  const userGroups = groups.filter((g) => g.protocolType === "consumer");

  if (userGroups.length > 0) {
    console.log(`\nConsumer groups (${userGroups.length}):`);
    for (const g of userGroups.sort((a, b) => a.groupId.localeCompare(b.groupId))) {
      console.log(`  ${g.groupId}  [${g.protocolType}]`);
    }
  }

  console.log("");
  await admin.disconnect();
}

main().catch((err) => { console.error(err); process.exit(1); });
