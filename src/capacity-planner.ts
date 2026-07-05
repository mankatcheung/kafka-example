/**
 * Kafka Capacity Planner
 *
 * Estimates the minimum number of brokers needed based on four independent
 * constraints. The actual broker count is the maximum across all of them.
 *
 * Usage:
 *   npm run capacity:plan
 *   -- or edit the WORKLOAD block below and re-run --
 */

// ─── Edit this block to match your workload ──────────────────────────────────

const WORKLOAD = {
  // Traffic
  messagesPerSecond:   10_000,   // peak write rate (all producers combined)
  avgMessageBytes:     1_024,    // average message size in bytes (1 KB)
  consumerGroups:      3,        // number of independent consumer groups

  // Durability
  replicationFactor:   3,        // how many copies of each message (typically 3)
  retentionDays:       7,        // how long to keep messages on disk

  // Per-broker hardware limits (conservative estimates for a cloud VM)
  networkBandwidthMbps:  1_000,  // NIC bandwidth in Mbps (1 Gbps)
  diskCapacityGB:        500,    // usable disk per broker in GB
  diskThroughputMBps:    200,    // sequential write speed per broker

  // Safety margin — never run brokers above this utilisation
  targetUtilisationPct:  60,     // leave 40 % headroom for spikes and rebalances
};

// ─────────────────────────────────────────────────────────────────────────────

function ceil(n: number) { return Math.ceil(n); }
function pct(n: number)  { return (n * 100).toFixed(1) + "%"; }
function mb(bytes: number) { return (bytes / 1024 / 1024).toFixed(2) + " MB/s"; }
function gb(bytes: number) { return (bytes / 1024 / 1024 / 1024).toFixed(2) + " GB"; }
function row(label: string, value: string, note = "") {
  const pad = 42;
  console.log("  " + label.padEnd(pad) + value + (note ? `  (${note})` : ""));
}

function section(title: string) {
  console.log("\n┌─ " + title);
}

function divider() {
  console.log("─".repeat(68));
}

function brokerLine(constraint: string, n: number, reason: string) {
  console.log(`  ${String(n).padStart(3)} broker(s)  ←  ${constraint.padEnd(18)} ${reason}`);
}

// ─── Derived throughput numbers ───────────────────────────────────────────────

const w = WORKLOAD;

// Bytes/s written by producers (ingress)
const writeBytesPerSec = w.messagesPerSecond * w.avgMessageBytes;

// Each follower independently fetches from the leader → (RF-1) × write traffic
const replicationBytesPerSec = writeBytesPerSec * (w.replicationFactor - 1);

// Each consumer group reads the full stream
const consumerBytesPerSec = writeBytesPerSec * w.consumerGroups;

// Total bytes/s crossing each broker's NIC (shared evenly across brokers):
//   producer writes + replication fetches + consumer reads
const totalNetworkBytesPerSec = writeBytesPerSec + replicationBytesPerSec + consumerBytesPerSec;

// Total bytes stored across the cluster
const retentionSeconds = w.retentionDays * 86_400;
const totalStorageBytes = writeBytesPerSec * retentionSeconds * w.replicationFactor;

// Usable capacity after safety margin
const usableFraction = w.targetUtilisationPct / 100;
const usableNetworkBytesPerBroker = (w.networkBandwidthMbps * 1024 * 1024 / 8) * usableFraction;
const usableDiskBytesPerBroker = w.diskCapacityGB * 1024 * 1024 * 1024 * usableFraction;
const usableDiskThroughputPerBroker = w.diskThroughputMBps * 1024 * 1024 * usableFraction;

// ─── Four constraints ─────────────────────────────────────────────────────────

// 1. Network: total traffic ÷ usable bandwidth per broker
const brokersByNetwork = ceil(totalNetworkBytesPerSec / usableNetworkBytesPerBroker);

// 2. Disk throughput: (write + replication) ÷ usable sequential write speed
//    (consumers read from page cache, not disk, so excluded)
const diskWriteBytesPerSec = writeBytesPerSec + replicationBytesPerSec;
const brokersByDiskThroughput = ceil(diskWriteBytesPerSec / usableDiskThroughputPerBroker);

// 3. Disk capacity: total retained data ÷ usable disk per broker
const brokersByDiskCapacity = ceil(totalStorageBytes / usableDiskBytesPerBroker);

// 4. Fault tolerance: must have at least RF brokers so every replica
//    can sit on a different broker; losing one still satisfies min.insync.replicas
const brokersByFaultTolerance = w.replicationFactor;

const minimumBrokers = Math.max(
  brokersByNetwork,
  brokersByDiskThroughput,
  brokersByDiskCapacity,
  brokersByFaultTolerance,
);

// Recommended = minimum + 1 so a single broker failure doesn't push the
// remaining brokers above the target utilisation
const recommendedBrokers = minimumBrokers + 1;

// ─── Output ───────────────────────────────────────────────────────────────────

console.log("\n╔══════════════════════════════════════════════════════════════════╗");
console.log("║                  Kafka Capacity Planner                         ║");
console.log("╚══════════════════════════════════════════════════════════════════╝");

section("Workload inputs");
row("Messages / second",        w.messagesPerSecond.toLocaleString());
row("Avg message size",         (w.avgMessageBytes / 1024).toFixed(1) + " KB");
row("Consumer groups",          String(w.consumerGroups));
row("Replication factor",       String(w.replicationFactor));
row("Retention",                w.retentionDays + " days");
row("Target utilisation",       pct(usableFraction), "headroom for spikes");

section("Derived traffic");
row("Producer ingress",         mb(writeBytesPerSec));
row("Replication traffic",      mb(replicationBytesPerSec), `(RF-1) × ingress`);
row("Consumer egress",          mb(consumerBytesPerSec),    `${w.consumerGroups} groups × ingress`);
row("Total network",            mb(totalNetworkBytesPerSec));
row("Total storage (cluster)",  gb(totalStorageBytes),      `ingress × RF × retention`);

section("Constraint 1 — Network bandwidth");
row("Usable bandwidth / broker", mb(usableNetworkBytesPerBroker), `${w.networkBandwidthMbps} Mbps × ${pct(usableFraction)}`);
row("Brokers needed",            brokersByNetwork + "");

section("Constraint 2 — Disk throughput");
row("Write + replication",       mb(diskWriteBytesPerSec));
row("Usable throughput / broker",mb(usableDiskThroughputPerBroker), `${w.diskThroughputMBps} MB/s × ${pct(usableFraction)}`);
row("Brokers needed",            brokersByDiskThroughput + "");

section("Constraint 3 — Disk capacity");
row("Total data to store",       gb(totalStorageBytes));
row("Usable disk / broker",      gb(usableDiskBytesPerBroker), `${w.diskCapacityGB} GB × ${pct(usableFraction)}`);
row("Brokers needed",            brokersByDiskCapacity + "");

section("Constraint 4 — Fault tolerance");
row("Replication factor",        String(w.replicationFactor), "need at least RF brokers");
row("Brokers needed",            brokersByFaultTolerance + "");

console.log("\n" + "═".repeat(68));
console.log("  Constraint summary:");
console.log("");
brokerLine("Network",        brokersByNetwork,        `${mb(totalNetworkBytesPerSec)} total vs ${mb(usableNetworkBytesPerBroker)}/broker`);
brokerLine("Disk throughput",brokersByDiskThroughput, `${mb(diskWriteBytesPerSec)} writes vs ${mb(usableDiskThroughputPerBroker)}/broker`);
brokerLine("Disk capacity",  brokersByDiskCapacity,   `${gb(totalStorageBytes)} data vs ${gb(usableDiskBytesPerBroker)}/broker`);
brokerLine("Fault tolerance",brokersByFaultTolerance, `RF = ${w.replicationFactor}`);
console.log("");
divider();
console.log(`  Minimum brokers required : ${minimumBrokers}`);
console.log(`  Recommended (min + 1)    : ${recommendedBrokers}  ← use this number`);
console.log("─".repeat(68));

console.log(`
  The +1 ensures that if one broker goes down, the remaining
  ${minimumBrokers} brokers can absorb its load while still staying under
  the ${w.targetUtilisationPct}% utilisation target.

  Bottleneck: ${
    brokersByNetwork >= brokersByDiskThroughput &&
    brokersByNetwork >= brokersByDiskCapacity &&
    brokersByNetwork >= brokersByFaultTolerance
      ? "Network bandwidth"
      : brokersByDiskThroughput >= brokersByDiskCapacity &&
        brokersByDiskThroughput >= brokersByFaultTolerance
        ? "Disk throughput"
        : brokersByDiskCapacity >= brokersByFaultTolerance
          ? "Disk capacity"
          : "Fault tolerance (minimum RF)"
  }
`);
