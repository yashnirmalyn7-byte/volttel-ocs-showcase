# VoltTel OCS — Automated 5G Real-Time Charging & Policy Showcase

A standalone **Telecom Online Charging System (OCS / PCRF)** technical showcase built for engineering/architecture deep-dives on **Volt Active Data (VoltDB) 15.2.0**.

Unlike manual click-through demos, **VoltTel OCS** ships with a built-in **automated real-time traffic simulator**, **6 one-click scenario launchers**, rolling **60-second SVG telemetry charts**, **Single-Partition vs Multi-Partition latency percentile splits**, a **custom async stress-test lab**, and live **`@Statistics` / `@AdHoc` SQL introspection**.

---

## Quickstart

### Option A — Instant Preview (No Docker Needed)
```bash
./start.sh
```
Open **http://localhost:8090**. Runs in `DEMO_MODE` (in-memory simulation mirroring the exact schema, TTL window, policy rules, and MVs) so you can explore the UI immediately.

### Option B — Live VoltDB 15.2.0 (Single-Node, 4 Partitions)
Ensure `.env` points to your license file (see [.env.example](.env.example)), then:
```bash
docker compose up -d
./voltdb/init-db.sh
./start.sh
```
The dashboard header automatically turns green: **`VOLTDB_LIVE · 15.2.0 Developer Edition`**.

### Option C — 2-Node High-Availability Cluster (`kfactor=1`) + Live Failover
```bash
docker compose down -v
docker compose -f docker-compose.ha.yml up -d
VOLTDB_CONTAINER=volttel-voltdb-1 ./voltdb/init-db.sh
VOLTDB_HOSTS=127.0.0.1:21212,127.0.0.1:21213 ./start.sh
```
Test live failover mid-stream while automated traffic is running:
```bash
docker stop volttel-voltdb-2   # node1 keeps serving with zero downtime!
docker start volttel-voltdb-2  # replica rejoins cleanly
```

### Option D — Optional Live Apache Kafka Streaming
```bash
docker compose -f docker-compose.kafka.yml up -d
```
`EventStreamBridge` auto-detects `localhost:9092` and enables the real Kafka Producer + Consumer on topic `volttel.policy.events`.

---

## VoltDB Features Showcased

| Feature | Implementation | Where to See It |
| --- | --- | --- |
| **Single-Partition ACID** | `ReserveQuota`, `CommitUsage`, `TopUpSubscriber` partitioned on `BIGINT subscriber_id` | Live Telemetry + Subscriber Inspector |
| **Multi-Partition Serializability** | `TransferFamilyQuota` atomic debit/credit across two partitions | `Multi-P Mix` scenario & latency chart split |
| **Replicated Local Joins** | `tariff_plans`, `policy_rules`, `cell_towers` replicated to every site | `Roaming Surge` + Policy Engine live flip |
| **Native TTL Expiration** | `usage_window_events` (`USING TTL 60 SECONDS`), `cdr_events` (`600 SECONDS`) | `Burst Storm` + Subscriber TTL countdown bars |
| **Inline Materialized Views** | `mv_decision_stats`, `mv_tower_load`, `mv_alert_summary`, `mv_subscriber_tier` | Tower grid, Decision summary & SQL Lab |
| **Strict Determinism** | `getTransactionTime()` in every procedure (no random/wall-clock drift) | `kfactor=1` HA failover proof |
| **Export Stream + Kafka + Webhooks** | `policy_event_stream` → `EventStreamBridge` → Kafka + HMAC-SHA256 webhooks | Streams, Kafka & Webhooks tab |
| **Partition Skew vs Parallelism** | Live `@Statistics TABLE, 0` + `Hotspot Skew` scenario | Partitions & Cluster tab + Stress-Test Lab |

---

## Automated Interview Scenarios (1-Click)

1. **5G Rush** (`NORMAL_RUSH`) — Balanced baseline across 40 subscribers & 4 US home towers.
2. **Burst Storm** (`VELOCITY_STORM`) — Hammers 3 subscribers past 60s TTL thresholds to trigger throttling/blocks and watch auto-recovery via TTL expiration.
3. **SIM-Box Wave** (`SIMBOX_WAVE`) — Alternates US/JP/UK/BR towers inside seconds to trigger `IMPOSSIBLE_TRAVEL` blocks & async export events.
4. **Hotspot Skew** (`PARTITION_BURST`) — Concentrates 95% of traffic on `SUB-1001` to show single-core partition queuing live.
5. **Multi-P Mix** (`MULTI_PART_MIX`) — 50% cross-partition transfers alongside single-partition CCR-I calls to compare `p50/p95/p99` latency distributions.
6. **Roaming Surge** (`ROAMING_WAVE`) — Heavy roaming traffic; flip `ROAMING_BLOCK` live in Policy Engine to demonstrate instant cluster-wide rule propagation.

---

## Clean Shutdown

```bash
# Stop the dashboard with Ctrl+C, then stop containers:
docker compose down
docker compose -f docker-compose.ha.yml down
docker compose -f docker-compose.kafka.yml down
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for Mermaid architecture, process flow, and ER diagrams.
