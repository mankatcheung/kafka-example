# Kafka TypeScript Demo

Six self-contained use cases demonstrating the most common Kafka patterns, running on a **3-broker KRaft cluster** — no Zookeeper required. Implemented in TypeScript with [KafkaJS](https://kafka.js.org/).

## Prerequisites

- [Docker](https://www.docker.com/) and Docker Compose
- Node.js 18+

## Quick start

```bash
# Install dependencies
npm install

# Start the 3-broker Kafka cluster + Kafka UI (~30 s on first pull)
npm run kafka:up

# Verify the cluster is healthy and see broker topology
npm run cluster:info

# Run all demos in sequence
npm run demo:all

# Tear down when done
npm run kafka:down
```

Browse topics, partitions, and messages visually at **http://localhost:8080** (Kafka UI).

---

## Cluster architecture

The cluster runs three brokers in **KRaft mode** — each broker simultaneously acts as a KRaft controller, so the cluster self-manages leader election and metadata without any external coordinator.

```
┌─────────────────────────────────────────────────────┐
│                   Kafka Cluster                     │
│                                                     │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────┐ │
│  │   broker-1   │  │   broker-2   │  │ broker-3  │ │
│  │ :9092 (host) │  │ :9094 (host) │  │:9096(host)│ │
│  │  controller* │  │              │  │           │ │
│  └──────────────┘  └──────────────┘  └───────────┘ │
│         * active controller is elected by KRaft     │
└─────────────────────────────────────────────────────┘
              │
         kafka-ui :8080
```

Every topic is created with **3 partitions** and **replication factor 3**, so each partition's leader sits on a different broker. The cluster tolerates one broker failure: `MIN_INSYNC_REPLICAS=2` means writes succeed as long as at least two replicas are in sync.

```bash
# See live broker roles, partition leaders, ISR, and consumer groups
npm run cluster:info
```

---

## Use cases

### 1. Publish / Subscribe — `npm run demo:pubsub`

**Topic:** `news-articles`

One producer publishes news articles. Two completely independent consumer groups each receive every article:

| Consumer group | What it does |
|---|---|
| `email-notifier` | Sends an email alert for each article |
| `analytics-service` | Records a page-view event for each article |

**Key concept:** Consumer groups maintain independent read cursors over the same topic log. Adding a new subscriber never affects existing ones, and no coordination between groups is required.

```
Producer ──► news-articles ──► email-notifier     (every message)
                          └──► analytics-service  (every message)
```

---

### 2. Event Sourcing — `npm run demo:event-sourcing`

**Topic:** `order-events`

The full lifecycle of an order is modelled as an ordered stream of immutable events:

```
ORDER_PLACED → ORDER_CONFIRMED → ORDER_SHIPPED → ORDER_DELIVERED
```

State is never stored directly. Instead it is **derived by replaying events** through a pure reducer function. The demo prints the final projected state and the complete audit trail.

**Key concepts:**
- Append-only log as the source of truth
- Pure reducer: `(currentState, event) => nextState` — no mutation
- Time travel: replay up to any offset to reconstruct past state
- Full audit trail at zero extra cost

---

### 3. Stream Processing — `npm run demo:stream-processing`

**Topics:** `sensor-readings` → `sensor-aggregates`

A temperature sensor emits a reading every 500 ms. A stream processor groups readings into **3-second tumbling windows** and computes per-window statistics (min, max, average), publishing results to a second topic.

```
SENSOR-1 ──► sensor-readings ──► processor ──► sensor-aggregates
                                  (window)       (min/max/avg)
```

**Key concepts:**
- Stateful stream processing without buffering all data in memory
- Tumbling (non-overlapping) time windows keyed by event timestamp
- Producer → processor → output topic pipeline
- Real-world analogue: IoT telemetry, financial tick roll-ups, metrics aggregation

---

### 4. Dead Letter Queue — `npm run demo:dlq`

**Topics:** `payments` → `payments.dlq`

A payment processor validates and processes payment events. Messages that fail — invalid data or transient errors — are routed to a dedicated DLQ topic with full error metadata attached instead of being silently dropped or retrying forever.

```
payments ──► processor ──► ✓ processed
                       └──► ✗ payments.dlq  (with error metadata)
```

Failures demonstrated:

| Payment | Failure reason |
|---|---|
| PAY-002 | Negative amount |
| PAY-003 | Simulated gateway timeout |
| PAY-004 | Unsupported currency (BTC) |
| PAY-006 | Missing `customerId` |

A DLQ inspector reads the dead letter topic and prints each failed message so it can be inspected, corrected, and replayed.

---

### 5. Resilient Producer / Outbox — `npm run demo:resilient`

**Topic:** `orders`

Demonstrates how to prevent message loss when Kafka is unavailable, and how to recover when it comes back.

```
Kafka DOWN  →  producer  →  outbox.jsonl  (local file buffer)
Kafka UP    →  relay drains outbox.jsonl  →  Kafka
```

Two layers of protection:
- **Layer 1 — KafkaJS retries:** handles brief transient failures with exponential backoff automatically.
- **Layer 2 — Outbox pattern:** when retries are exhausted, messages are persisted to a local file. An outbox relay re-publishes them in order once Kafka is reachable again, guaranteeing at-least-once delivery with no data loss.

---

### 6. Centralized Logging — `npm run demo:logging`

**Topic:** `app-logs`

Three microservices emit structured JSON log entries to a single topic. Two independent consumer groups process the same stream simultaneously:

```
[service-api ] ─┐
[service-auth] ─┼──► app-logs ──► log-storage   (writes to file / Elasticsearch)
[service-db  ] ─┘           └──► log-alerter   (fires on ERROR / CRITICAL)
```

The demo also shows **log replay**: seeking back to the beginning of the topic to filter and re-read only `ERROR+` entries from a specific service — without any changes to the producers or other consumers.

---

## Project structure

```
kafka-example/
├── docker-compose.yml                     # 3-broker KRaft cluster + Kafka UI
├── package.json
├── tsconfig.json
└── src/
    ├── kafka-client.ts                    # shared client, waitForKafka, ensureTopics
    ├── cluster-info.ts                    # prints broker/partition/ISR topology
    ├── capacity-planner.ts                # estimates broker count from workload
    ├── run-all.ts                         # runs all six demos in sequence
    └── use-cases/
        ├── pub-sub/
        │   ├── producer.ts
        │   ├── consumer.ts
        │   └── run.ts
        ├── event-sourcing/
        │   ├── events.ts                  # types + pure reducer
        │   └── run.ts
        ├── stream-processing/
        │   └── run.ts
        ├── dead-letter-queue/
        │   └── run.ts
        ├── resilient-producer/
        │   ├── outbox.ts                  # file-based outbox store
        │   ├── resilient-producer.ts      # producer with outbox fallback
        │   └── run.ts
        └── centralized-logging/
            ├── log-entry.ts               # structured log types
            ├── log-producer.ts            # KafkaLogger per service
            └── run.ts
```

## npm scripts

| Script | Description |
|---|---|
| `npm run kafka:up` | Start the 3-broker cluster via Docker Compose |
| `npm run kafka:down` | Stop and remove all containers |
| `npm run kafka:logs` | Stream logs from all three brokers |
| `npm run cluster:info` | Print broker topology, partition leaders, ISR, consumer groups |
| `npm run capacity:plan` | Estimate broker count needed for a given workload |
| `npm run demo:pubsub` | Run the pub/sub demo |
| `npm run demo:event-sourcing` | Run the event sourcing demo |
| `npm run demo:stream-processing` | Run the stream processing demo |
| `npm run demo:dlq` | Run the dead letter queue demo |
| `npm run demo:resilient` | Run the resilient producer / outbox demo |
| `npm run demo:logging` | Run the centralized logging demo |
| `npm run demo:all` | Run all six demos in sequence |
| `npm run build` | Compile TypeScript to `dist/` |

## Infrastructure

Docker Compose brings up four services. No Zookeeper — Kafka 3.7 (Confluent 7.7) runs in **KRaft mode**, where brokers handle metadata consensus internally via the Raft protocol.

| Service | Host port(s) | Purpose |
|---|---|---|
| `kafka-1` | 9092, 29092 | Broker + KRaft controller |
| `kafka-2` | 9094, 29094 | Broker + KRaft controller |
| `kafka-3` | 9096, 29096 | Broker + KRaft controller |
| `kafka-ui` | 8080 | Web UI — topics, partitions, messages, consumer groups |

Each broker exposes two ports: the **external** port (host → broker, used by the TypeScript demos) and the **internal** port (container → container, used by Kafka UI and inter-broker replication).

## Capacity planning

Edit the `WORKLOAD` block in `src/capacity-planner.ts` to model your own scenario:

```bash
npm run capacity:plan
```

The planner evaluates four independent constraints — network bandwidth, disk throughput, disk capacity, and fault tolerance — and outputs the minimum and recommended broker count with a per-constraint breakdown.
