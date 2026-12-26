# VoltTel OCS — Consolidated 8-Step Interview Demo Guide

A complete, self-contained walkthrough for presenting **VoltTel OCS** (5G Real-Time Online Charging & Policy Control on **Volt Active Data 15.2.0**). Every step uses the exact same 6 sections—including a **plain-English real-world scenario** you can speak to without needing a telecom background.

---

## Pre-Demo Checklist (2 Minutes)

```bash
# 1. Start Docker Desktop, then launch live VoltDB 15.2.0 (single-node, 4 partitions):
docker compose up -d && ./voltdb/init-db.sh && ./start.sh

# 2. (Optional) Start live Apache Kafka in a second terminal:
docker compose -f docker-compose.kafka.yml up -d

# 3. Open the dashboard:
#    http://localhost:8090
#    Verify the top-right badge reads green: VOLTDB_LIVE · 15.2.0 Developer Edition
```

| Step | Scenario / Tab | Core VoltDB Feature |
| --- | --- | --- |
| **1** | `5G Rush` → Live Telemetry | Single-Partition ACID & Replicated Zero-Hop Joins |
| **2** | `Burst Storm` → Subscriber & TTL Inspector | Native `USING TTL 60 SECONDS` Sliding Window |
| **3** | `SIM-Box Wave` + Surgical `US → JP` Test | Inline Stateful Fraud Detection & Atomic Blocking |
| **4** | `Multi-P Mix` → Live Telemetry | Multi-Partition Strict Serializability & Latency Split |
| **5** | `Hotspot Skew` → Partitions + Stress-Test Lab | Shared-Nothing Partitioning & `@Statistics TABLE` |
| **6** | `Roaming Surge` → Policy Engine & SQL Lab | Live Replicated Rule Propagation & Editable Thresholds |
| **7** | Policy Engine & SQL Lab (`@AdHoc` Presets) | Synchronous Inline Materialized Views & Live SQL |
| **8** | Streams, Kafka & Webhooks (+ Optional 2-Node HA) | Non-Blocking Export Streams, HMAC Webhooks, Kafka & `kfactor=1` HA |

> **Demo Tip — Keeping Baseline Tests Green:** Default burst rules are tight (`BURST_THROTTLE = 6`, `BURST_BLOCK = 12` events/60s across 40 subscribers) so `Burst Storm` fires immediately. If you want `5G Rush`, `Multi-P Mix`, `Hotspot Skew`, or benchmarks to stay green, go to **Policy Engine & SQL Lab** and edit them inline (e.g., `40` / `80`) and click **Save**—then dial them back down before Step 2 if desired.

---

## Step 1 of 8 — Live Baseline Traffic (`5G Rush`)

### 1. Real-World Scenario (Plain English)
Think of a mobile carrier (like **AT&T, Verizon, T-Mobile, or Jio**) during a busy evening commute when millions of phones are simultaneously watching video, taking calls, and loading maps.

Every time a phone wants to use data or place a call, the **cell tower** asks the carrier's billing brain (**OCS — Online Charging System**) for permission first:
> *"Subscriber Aarav (`SUB-1001`) at the San Francisco tower wants **2 MB of 5G data**. Is his account active? Does he have enough prepaid balance/data left? How much does his plan charge per MB? Reserve that slice right now!"*

That request is labeled **`CCR-I`** (*Credit-Control-Request Initial*). The carrier reserves a small chunk of data, deducts the exact price from the subscriber's wallet, writes a receipt (**CDR** — *Call Detail Record*) to `cdr_events`, and replies **`GRANTED`** fast enough that video never buffers.

- **Analogy:** *"A real-time prepaid debit check for every few megabytes of data your phone uses—multiplied by millions of subscribers hitting cell towers at the same second."*
- **Quick terms:** `5QI-9` = normal internet data lane; `5QI-1` = priority voice call lane.

### 2. What to Do in the UI
1. Open **http://localhost:8090** and point to the green header badge: **`VOLTDB_LIVE · 15.2.0 Developer Edition`** (`1 node · 4 partitions · k=0`).
2. Stay on the **Live Telemetry** tab.
3. Click **`5G Rush`** in the **QUICK SCENARIOS** bar (or click **▶ Start Live Traffic** and set **Target TPS** to ~`35`).
4. Let it run for 10–15 seconds and highlight:
   - The **Rolling 60s Throughput & Decisions** chart filling in **emerald green (`GRANTED`)**.
   - The **Single-Partition Latency** KPI card (`p50` / `p99`).
   - The **Live Cell Tower Load Grid** incrementing evenly across the 4 US home towers (`US-WEST-01`, `US-WEST-02`, `US-EAST-01`, `US-SOUTH-01`).
   - The **Real-Time CDR Stream** table ticking below with live `CCR-I` rows and integer-micros charges.

### 3. VoltDB Feature Highlighted
- **Single-Partition ACID Stored Procedures** (`ReserveQuota`, routed by `BIGINT subscriber_id`).
- **Replicated Reference Tables** (`tariff_plans`, `policy_rules`, `cell_towers`) enabling **zero-hop local joins** inside every partition.

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (PostgreSQL / Oracle / MySQL):** Standard RDBMSs use buffer pools, B-tree locks, MVCC undo logs, and multiple network round-trips (`SELECT` → app logic → `UPDATE` → `INSERT`). VoltDB moves the procedure *to the data* on a single-threaded partition core with **zero locks, zero latches, and one network hop**.
- **vs. NoSQL (Cassandra / DynamoDB / MongoDB):** NoSQL shards writes but typically drops cross-table joins and strong multi-row transactions (forcing eventual consistency or optimistic retry loops on hot wallets). VoltDB delivers sharded horizontal scale **plus** relational joins and strict serializability in a single call.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — Replicated tables (`tariff_plans`, `policy_rules`, `cell_towers`); co-located `PARTITION TABLE ... ON COLUMN subscriber_id` tables.
- [voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java) — Single-partition atomic check, integer-micros rating, wallet deduction, session insert, and CDR write.
- [voltdb/seed.sql](voltdb/seed.sql) — 40 subscribers, 4 tariff plans, 6 policy rules, 8 cell towers.
- [src/main/java/com/volttel/service/TrafficSimulator.java](src/main/java/com/volttel/service/TrafficSimulator.java) — `NORMAL_RUSH` scenario generator.

### 6. Benefits Realized
- **Predictable Low Latency:** One round-trip and zero lock waits keep `p99` tightly bounded even under bursts.
- **Compute & Infrastructure Savings:** Removes external tariff/config caches (Redis/Memcached) and lock-management CPU overhead—more TPS per core.
- **Financial & Quota Accuracy:** Integer micros (`$1 = 1,000,000`) plus strict serializability prevent IEEE-754 rounding drift and double-spending race conditions.
- **Simplified Architecture:** One VoltDB cluster replaces the classic "app lock manager + cache + DB + retry loop" stack.

---

## Step 2 of 8 — `Burst Storm` & Native TTL Self-Healing

### 1. Real-World Scenario (Plain English)
Imagine a malfunctioning smart sensor, a rogue app stuck in a retry loop, or someone abusing an "unlimited" plan suddenly hammers a cell tower with dozens of rapid-fire requests inside a few seconds.

To protect everyone else's signal, the carrier enforces a **rolling 60-second speed limit**:
- **Normal (below throttle threshold):** Full-speed green light (`GRANTED`).
- **Too fast (above `BURST_THROTTLE`):** Speed is automatically capped (`GRANTED_THROTTLED`).
- **Extreme burst (above `BURST_BLOCK`):** New requests are temporarily cut off (`BLOCKED_POLICY`).
- **Automatic healing:** Once 60 seconds pass after traffic calms down, the old request records **vanish automatically** and the customer returns to full speed with zero manual intervention or support tickets.

- **Analogy:** *"A nightclub bouncer with a 60-second stopwatch—rush the door too many times and you get slowed down or paused; calm down for a minute and you're automatically let back in with no manual reset."*

### 2. What to Do in the UI
1. Click **`Burst Storm`** in the **QUICK SCENARIOS** bar (hammers `SUB-1001`, `SUB-1002`, and `SUB-1003` for 20 seconds).
2. Watch **Live Telemetry** flip from green (`GRANTED`) → **amber (`GRANTED_THROTTLED`)** → **red (`BLOCKED_POLICY`)**, while **60s TTL Window Rows** climbs sharply.
3. Open the **Subscriber & TTL Inspector** tab and select **`SUB-1001`** (Aarav Mehta).
4. Point to the **Live 60s TTL Window (`usage_window_events`)** list on the left—every row displays a live **countdown bar (`Xs left`)**.
5. Stop the scenario (or let it finish), wait ~60 seconds, and click **↻ Refresh** — expired rows disappear automatically and the window drops to **`0 rows`**.

### 3. VoltDB Feature Highlighted
- **Native Table-Level TTL (`USING TTL 60 SECONDS ON COLUMN event_ts`)** on `usage_window_events` (and `600 SECONDS` on `cdr_events`).
- **Co-Located Sliding-Window Aggregation** inside the same single-partition transaction.

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (PostgreSQL / Oracle / MySQL):** Standard SQL databases have no native row TTL—teams write cron `DELETE` batches that cause table bloat, vacuum storms, index churn, and lock spikes during peak load. VoltDB auto-evicts expired rows inside RAM with zero cleanup code.
- **vs. NoSQL + Redis Sidecar:** Adding Redis solely for TTL rate-limiting introduces a second distributed system, dual-write drift ("quota deducted in DB, counter missed in Redis"), and an extra network hop on every request. VoltDB keeps both the **wallet balance** and the **60s velocity window** in the exact same ACID partition.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — `CREATE TABLE usage_window_events (...) USING TTL 60 SECONDS ON COLUMN event_ts;` (co-located on `subscriber_id`).
- [voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java) — Queries the 60s window with deterministic `getTransactionTime()`, enforces `BURST_THROTTLE` / `BURST_BLOCK`, and inserts the new row atomically.
- [voltdb/procedures/src/main/java/com/volttel/procs/GetSubscriberInspector.java](voltdb/procedures/src/main/java/com/volttel/procs/GetSubscriberInspector.java) — Returns live `usage_window_events` rows for the inspector UI.
- [src/main/java/com/volttel/service/TrafficSimulator.java](src/main/java/com/volttel/service/TrafficSimulator.java) — `VELOCITY_STORM` scenario driver.

### 6. Benefits Realized
- **Zero Extra Infrastructure:** Eliminates Redis clusters and stream processors (Flink/Spark) just for sliding-window rate limits.
- **Bounded Memory Usage:** RAM stays capped to the last 60 seconds of active telemetry instead of growing indefinitely.
- **Zero Consistency Bugs:** Velocity count and wallet deduction commit atomically—no cache/DB split-brain.
- **No Housekeeping Latency Spikes:** Eliminates scheduled `DELETE` batches and vacuum pauses.

---

## Step 3 of 8 — `SIM-Box Wave` (Impossible Travel & Inline Fraud Blocking)

### 1. Real-World Scenario (Plain English)
Imagine a phone connects to a cell tower in **San Francisco (`US`)**, and **2 seconds later** the exact same SIM card identity (**IMSI**) sends a request from **Tokyo (`JP`)** or **São Paulo (`BR`)**.

No human can cross the ocean in 2 seconds. In telecom, that signals **SIM Cloning** or **SIM-Box / Roaming Bypass Fraud**, where scammers hijack SIM credentials to run expensive international traffic on someone else's bill.

Legacy systems catch this **hours later** in batch fraud reports—after thousands of dollars are lost. Here, the carrier blocks it **synchronously before handing out a single kilobyte** (`BLOCKED_POLICY`, `$0.00` charged) and raises a `CRITICAL` alert automatically.

- **Analogy:** *"The telecom version of your bank blocking a credit card swiped in San Francisco and Tokyo within two seconds—happening inline inside the database before a single megabyte is granted."*

### 2. What to Do in the UI
**Part A — Automated wave:**
1. Click **`SIM-Box Wave`** in the **QUICK SCENARIOS** bar (alternates `SUB-1004`–`1009` rapidly between US home towers and `JP`/`UK`/`SG`/`BR` towers).
2. On **Live Telemetry**, point to red **`BLOCKED_POLICY`** bars, amber-bordered roaming towers lighting up, and CDR reasons like **`IMPOSSIBLE_TRAVEL:US->JP`** (`$0.00` charged).

**Part B — Crystal-clear side-by-side proof (`US` allowed → `JP` blocked):**
1. Click **`■ Stop`** so no background wave floods your test subscriber.
2. Open **Subscriber & TTL Inspector** and pick a quiet subscriber with **`0 rows`** in the 60s window (e.g., **`SUB-1039 · Meera Joshi`**).
3. Select **`US-WEST-01 (Home US)`** → click **`Send CCR-I`** → Result: **`GRANTED`** (`OK`, valid location).
4. Immediately switch to **`JP-TOK-01 (Roam JP)`** → click **`Send CCR-I`** → Result: **`BLOCKED_POLICY`** (`IMPOSSIBLE_TRAVEL:US->JP`, `$0.00`).
5. Show **Recent Subscriber CDRs** — both rows sit right next to each other (allowed first, blocked second!).

### 3. VoltDB Feature Highlighted
- **Inline Stateful Fraud Detection inside a Single-Partition ACID Procedure** (reads the subscriber's previous country inside the 60s TTL window and blocks *before* deducting quota).
- **Deterministic Read-Evaluate-Write Execution** with async `policy_event_stream` alert emission.

### 4. How VoltDB Differentiates Itself
- **vs. Batch Fraud Systems (Data Warehouse / Spark):** Catching fraud *after* the CDR lands means losing money first. Checking cross-country history inline on a traditional RDBMS triggers heavy index scans and lock waits. VoltDB keeps the hot 60-second trail in RAM right next to the subscriber row, so inline checks take microseconds.
- **vs. External Fraud Microservice + NoSQL:** Splitting billing and fraud across services creates a race window where multiple fraudulent requests sneak through before a "block" flag propagates. In VoltDB, check → block → alert → export happen in **one atomic decision**.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — `usage_window_events` (`idx_window_sub_ts`), `policy_alerts`, and `policy_event_stream`.
- [voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java) — `getRecentCountries` query (`ORDER BY event_ts DESC LIMIT 1`), `IMPOSSIBLE_TRAVEL` block logic, `policy_alerts` insert, and `policy_event_stream` emit.
- [voltdb/seed.sql](voltdb/seed.sql) — `IMPOSSIBLE_TRAVEL` rule (`enabled = 1`, `action = 'BLOCK'`).
- [src/main/java/com/volttel/service/TrafficSimulator.java](src/main/java/com/volttel/service/TrafficSimulator.java) — `SIMBOX_WAVE` scenario driver.

### 6. Benefits Realized
- **Stops Revenue Leakage Immediately:** Blocks fraud *before* granting data/voice—not hours later.
- **Zero Extra Network Hops:** No external fraud scoring API sitting in the charging critical path.
- **Zero Race Conditions:** Serial execution per partition stops concurrent SIM-Box sessions from slipping through.
- **Actionable Fraud Telemetry:** Every `CRITICAL` alert captures exact tower/country transitions (`US-WEST-01 -> JP-TOK-01`).

---

## Step 4 of 8 — `Multi-P Mix` (Multi-Partition ACID & Latency Split)

### 1. Real-World Scenario (Plain English)
Think of a **family mobile plan**—a parent (`SUB-1001`) transferring **$1.00 and shared data** to a teenager's phone (`SUB-1002`).

In a sharded database, those two accounts can live on **different partitions (or different servers)**. If the debit succeeds on Server A and the credit fails on Server B—or another call races in at the same millisecond—money disappears or gets counted twice.

Normal billing checks (`CCR-I`) touch **one** account (super fast, local). Family transfers touch **two** accounts on **different** partitions and must succeed or fail **together**—and this step lets you watch both curves side by side live.

- **Analogy:** *"Checking your own balance is a solo errand—fast and local. Transferring money to a family member on another server takes brief two-way coordination so nobody ever loses or duplicates a penny."*

### 2. What to Do in the UI
1. Go to the **Live Telemetry** tab.
2. Click **`Multi-P Mix`** in the **QUICK SCENARIOS** bar (50% cross-partition `TransferFamilyQuota` + 50% single-partition `ReserveQuota` for 20 seconds).
3. Point directly to:
   - **Single-Partition Latency** KPI (cyan) vs. **Multi-Partition Latency** KPI (purple), each showing its own **`p50` / `p99`**.
   - **Single-Partition vs Multi-Partition Latency (ms)** line chart — the **purple line** (`Multi-P Avg`) rides visibly above the **cyan line** (`Single-P Avg`).
   - Matching **`TRANSFER` / `WALLET`** debit/credit pairs in the **Real-Time CDR Stream** (`MULTI_PART_DEBIT->SUB-...` and `MULTI_PART_CREDIT<-SUB-...`).

### 3. VoltDB Feature Highlighted
- **Strictly Serializable Multi-Partition ACID Transactions** (`TransferFamilyQuota` omits `PARTITION ON TABLE` so VoltDB's coordinator executes it atomically across two partitions).
- **Separated Single-Partition vs. Multi-Partition Latency Telemetry.**

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (PostgreSQL / Oracle):** Relies on 2-phase locking (2PL), risking **deadlocks** (A→B and B→A simultaneously) and unpredictable lock-wait spikes. VoltDB orders multi-partition transactions deterministically—**zero deadlocks**, strict serializability, all-or-nothing execution.
- **vs. NoSQL (Cassandra / DynamoDB / MongoDB):** Sharded NoSQL stores avoid or heavily penalize cross-partition transactions, forcing developers to hand-code **Saga patterns**, compensating refunds, and retry queues. VoltDB supports both single-partition speed **and** genuine multi-partition ACID in one engine.

### 5. Code Artifacts Involved
- [voltdb/procedures/src/main/java/com/volttel/procs/TransferFamilyQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/TransferFamilyQuota.java) — Atomic cross-partition debit/credit with dual CDR rows (`-D` and `-C`).
- [voltdb/schema.sql](voltdb/schema.sql) — `CREATE PROCEDURE FROM CLASS com.volttel.procs.TransferFamilyQuota;`.
- [src/main/java/com/volttel/service/TelemetryMetrics.java](src/main/java/com/volttel/service/TelemetryMetrics.java) — Separate lock-free `spRing` and `mpRing` latency buffers computing rolling `p50`/`p95`/`p99`.
- [src/main/java/com/volttel/service/TrafficSimulator.java](src/main/java/com/volttel/service/TrafficSimulator.java) — `MULTI_PART_MIX` scenario driver.

### 6. Benefits Realized
- **Zero Lost Money & Zero Deadlocks:** Guaranteed all-or-nothing cross-shard transfers with no deadlocks or partial states.
- **Lower Engineering Complexity:** Replaces brittle Saga orchestrators, distributed locks (ZooKeeper/etcd), and nightly reconciliation scripts.
- **Honest Capacity Planning:** Seeing both latency curves teaches architects which hot paths must stay single-partition and how much budget to leave for rare multi-partition transactions.

---

## Step 5 of 8 — `Hotspot Skew` & Stress-Test Lab (Partitioning & Parallelism)

### 1. Real-World Scenario (Plain English)
Imagine a mobile carrier has **4 checkout lanes** (partitions `P0`–`P3`) serving millions of customers smoothly in parallel.

Now imagine one huge enterprise fleet account accidentally puts **5,000 GPS trucks under a single `subscriber_id`** (`SUB-1001`). Suddenly **95% of all requests pile up in lane #1**, while lanes #2, #3, and #4 sit nearly idle!

Even a blazing-fast database slows down when one partition key becomes a hotspot. Showing this proves you understand *why* choosing a high-cardinality partition key matters when designing real VoltDB schemas at scale.

- **Analogy:** *"Four super-fast cashiers don't help if 95% of shoppers stand in Cashier #1's line—VoltDB shines when traffic spreads evenly across partitions by an individual key like `subscriber_id`."*

### 2. What to Do in the UI
1. Click **`Hotspot Skew`** in the **QUICK SCENARIOS** bar (routes **95%** of traffic to **`SUB-1001`** for 18 seconds).
2. Switch to the **Partitions & Cluster** tab and watch **Live Partition Hit Distribution** (`P0`–`P3`) — one single partition spikes while the other three stay nearly flat.
3. Scroll to **Live `@Statistics TABLE` Partition Tuple Counts** to inspect real row counts and memory allocated across VoltDB partitions.
4. Open **Scenarios & Stress Test** and run two side-by-side benchmarks:
   - **Run 1:** Label = `Balanced 4P` · Requests = `300` · Concurrency = `12` · Multi-Part % = `0` · Hot-Key Skew % = **`0`**.
   - **Run 2:** Label = `HotKey 95%` · Requests = `300` · Concurrency = `12` · Multi-Part % = `0` · Hot-Key Skew % = **`95`**.
   - Compare the **Throughput Comparison (TPS)** SVG chart and **`Partition Split`** column.

### 3. VoltDB Feature Highlighted
- **Shared-Nothing Partitioned Architecture** (`PARTITION TABLE ... ON COLUMN subscriber_id`).
- **Single-Threaded Execution Sites** (each partition owns its data slice on one CPU core).
- **Live `@Statistics TABLE, 0` Partition Introspection.**

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (PostgreSQL / Oracle):** Single-node RDBMSs share locks, buffer pools, and WAL across cores, hitting diminishing returns as cores increase. VoltDB scales **linearly** across cores and servers because partitions share nothing.
- **vs. NoSQL (DynamoDB / Cassandra):** Hot keys cause throttling exceptions or force awkward random write-sharding workarounds that break strong reads. VoltDB exposes skew directly via `@Statistics TABLE` so architects validate key design upfront.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — Co-located `PARTITION TABLE ... ON COLUMN subscriber_id` across 5 tables.
- [src/main/java/com/volttel/service/VoltDbOcsEngine.java](src/main/java/com/volttel/service/VoltDbOcsEngine.java) — `client.callProcedure("@Statistics", "TABLE", 0)`.
- [src/main/java/com/volttel/service/TrafficSimulator.java](src/main/java/com/volttel/service/TrafficSimulator.java) — `PARTITION_BURST` scenario and `runBenchmark(...)`.
- [src/main/resources/web/app.js](src/main/resources/web/app.js) — `renderPartHitChart` and `renderBenchCharts`.

### 6. Benefits Realized
- **Linear Horizontal Scale:** Balanced keys saturate 100% of CPU cores across nodes—higher TPS per dollar of hardware.
- **Zero Inter-Core Lock Contention:** No cache-line bouncing or mutex waits on well-partitioned workloads.
- **Pre-Production Bottleneck Detection:** Side-by-side benchmarks catch hot-key skew before rollout instead of during peak outages.

---

## Step 6 of 8 — `Roaming Surge` & Live Policy Rule Flip

### 1. Real-World Scenario (Plain English)
Thousands of your carrier's customers are traveling abroad in **Tokyo, London, Singapore, and São Paulo**. Because they're using a foreign partner's towers, the carrier charges a **roaming surcharge** (`1.5×`–`2.0×`, shown in sky-blue as **`ROAMING_SURCHARGE`**).

Now imagine a **fraud spike or partner outage** hits roaming traffic, and operations hits the **Global Roaming Kill-Switch** (`ROAMING_BLOCK`)—or adjusts a live threshold mid-stream.

In legacy systems, updating a rule means editing a config service and waiting 30–300 seconds for app-node caches to expire, leaving servers temporarily disagreeing. Here, **one row update** inside VoltDB propagates to every partition **on the very next transaction**.

- **Analogy:** *"Pulling one breaker switch that shuts off international roaming across every cell tower on the very next millisecond—no cache TTL wait, no rolling restarts."*

### 2. What to Do in the UI
1. *(Optional: ensure `BURST_THROTTLE` / `BURST_BLOCK` are high enough, e.g., `40` / `80`, and toggle `IMPOSSIBLE_TRAVEL` off briefly if you want pure roaming surcharges first.)*
2. Click **`Roaming Surge`** in the **QUICK SCENARIOS** bar and show the **sky-blue (`ROAMING_SURCHARGE`)** bars and international towers lighting up on **Live Telemetry**.
3. Open **Policy Engine & SQL Lab** → flip **ON** **`ROAMING_BLOCK` (Global Roaming Kill-Switch)** (and optionally edit a numeric threshold inline and click **`Save`**!).
4. Jump back to **Live Telemetry** — traffic flips instantly from **sky-blue** to **red (`BLOCKED_POLICY`)** with reason **`ROAMING_BLOCK`**.
5. Flip **`ROAMING_BLOCK`** back **OFF** to watch blue roaming traffic resume immediately.

### 3. VoltDB Feature Highlighted
- **Atomic Updates to Replicated Reference Tables (`policy_rules`)** via `TogglePolicyRule`.
- **Linearizable Cluster-Wide Configuration Propagation.**

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS + External Config Cache (Redis / Config Server):** Services cache rules for 30–60s to avoid DB load—meaning half the fleet can enforce the old rule while half enforces the new one. VoltDB updates the replicated in-memory copy atomically across all nodes.
- **vs. Eventually Consistent NoSQL:** Stale replicas can continue approving blocked roaming requests while updates replicate asynchronously. VoltDB guarantees every transaction after commit sees the new rule immediately.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — `policy_rules` replicated across every partition site.
- [voltdb/procedures/src/main/java/com/volttel/procs/TogglePolicyRule.java](voltdb/procedures/src/main/java/com/volttel/procs/TogglePolicyRule.java) — `UPDATE policy_rules SET enabled = ?, threshold_value = ? WHERE rule_id = ?;`.
- [voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java) — Zero-hop local read ordered by `rule_id`.
- [src/main/resources/web/app.js](src/main/resources/web/app.js) — Live switch + editable threshold input wired to `POST /api/policy/toggle`.

### 6. Benefits Realized
- **Zero Propagation Lag:** Instant emergency kill-switches and threshold tuning across the whole cluster.
- **Zero Read Overhead:** Charging calls read active rules locally from RAM—no network hop.
- **No Config-Drift Bugs:** Every partition always agrees on the exact active rule set.
- **Operational Agility:** Respond to outages, surges, or fraud waves in under a second without redeploys.

---

## Step 7 of 8 — Inline Materialized Views & `@AdHoc` SQL Lab

### 1. Real-World Scenario (Plain English)
Picture a carrier's **Network Operations Center (NOC)** wallboard during New Year's Eve or a stadium game. Ops engineers constantly ask:
- *"How much revenue have we charged **right now** vs. how many requests are blocked?"*
- *"Which **cell tower** is overloaded this exact second?"*
- *"Which **policy alert** is firing most often?"*

Normally, those dashboards lag **minutes or hours** behind while data moves via ETL/Kafka to a data warehouse. With VoltDB, **summary tables update automatically inside the exact same transaction** as each customer request—so dashboards show reality with **zero lag**, and engineers can run live SQL straight against them.

- **Analogy:** *"Instead of counting paper receipts at closing time, the cash register updates the store's live scoreboard on every sale—so checking totals is instant and always 100% accurate."*

### 2. What to Do in the UI
1. On **Live Telemetry**, point to the **Live Cell Tower Load Grid** (`mv_tower_load`) and **Decision Breakdown & Alert Summary** (`mv_decision_stats`, `mv_alert_summary`).
2. Open **Policy Engine & SQL Lab** → scroll to **Live `@AdHoc` SQL Inspector**.
3. Click each preset pill and highlight the row count and millisecond latency:
   - **`mv_decision_stats`** — Counts, revenue (micros), and granted units grouped by decision & service type.
   - **`mv_tower_load`** — Live traffic totals per tower & country.
   - **`mv_alert_summary`** — Alert breakdown by type, severity, and action.
   - **`mv_subscriber_tier`** — Wallet balances & data usage grouped by plan and status.
   - **`TTL count`** — Exact row count inside `usage_window_events`.
   - **`@Statistics TABLE`** — Internal VoltDB tuple counts and memory across partitions.

### 3. VoltDB Feature Highlighted
- **Synchronous Inline Materialized Views** (`mv_decision_stats`, `mv_tower_load`, `mv_alert_summary`, `mv_subscriber_tier`).
- **Live `@AdHoc` SQL & System Procedure Introspection.**

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (PostgreSQL / Oracle):** Live `GROUP BY` scans hurt OLTP performance; standard materialized views require manual `REFRESH` commands and go stale in between. VoltDB updates materialized views **incrementally and synchronously** inside every commit—reads are instant $O(k)$ lookups.
- **vs. NoSQL + Separate Analytics Pipeline (DynamoDB + Kafka + Flink + ClickHouse):** Avoids standing up an entire streaming aggregation stack just for real-time `COUNT(*)` / `SUM(...)` rollups. VoltDB handles OLTP + real-time operational aggregates in one consistent engine.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — All 4 `CREATE VIEW ... AS SELECT ... GROUP BY ...` definitions.
- [voltdb/procedures/src/main/java/com/volttel/procs/GetNetworkSnapshot.java](voltdb/procedures/src/main/java/com/volttel/procs/GetNetworkSnapshot.java) — Single call reading all 4 MVs + `policy_rules` + TTL count.
- [src/main/java/com/volttel/service/VoltDbOcsEngine.java](src/main/java/com/volttel/service/VoltDbOcsEngine.java) — `runAdHocSql(...)` handling both `@AdHoc` SQL and `exec @Statistics ...`.
- [src/main/resources/web/index.html](src/main/resources/web/index.html) & [src/main/resources/web/app.js](src/main/resources/web/app.js) — Preset SQL pills and table renderer.

### 6. Benefits Realized
- **Zero Read-Time Scan Cost:** Dashboards read tiny pre-computed summary rows instead of scanning full CDR history every second.
- **Zero Staleness / Zero Lag:** Aggregates match committed transactions down to the millisecond.
- **Fewer Moving Parts:** Eliminates read-replica lag, refresh cron jobs, and extra stream-processing pipelines for operational rollups.
- **Live SQL Observability:** Standard SQL lets SREs and architects inspect live system state directly.

---

## Step 8 of 8 — Async Export Stream, Kafka, Webhooks & Optional HA Failover

### 1. Real-World Scenario (Plain English)
Whenever the billing engine spots trouble—a `CRITICAL` impossible-travel alert, burst throttle, or roaming block—**other systems need to react right away**:
- **Customer apps / SMS gateways (Webhooks):** *"Text the customer: we blocked suspicious activity from Tokyo on your line."*
- **Security, SIEM & analytics teams (Kafka):** *"Publish every policy alert to a shared event bus so downstream teams can subscribe independently."*

Crucially, **external tools can be slow or temporarily down**. If the billing database waited on an HTTP call or Kafka broker before replying to a cell tower, calls would stall! Instead, VoltDB drops the alert into an internal **export stream** (`policy_event_stream`) in microseconds, finishes the transaction immediately, and lets a background bridge sign and deliver events asynchronously.

With the optional **2-node `kfactor=1` HA cluster**, even killing an entire database container mid-stream produces **zero downtime and zero lost state**, because both nodes run the exact same deterministic stored procedures synchronously.

- **Analogy:** *"Dropping a fraud memo into an 'Outbox' tray so the clerk immediately serves the next customer—a courier picks up the memos separately, stamps each one with a tamper-proof HMAC seal, and delivers them to Kafka and webhooks without holding up the line."*

### 2. What to Do in the UI
1. Open the **Streams, Kafka & Webhooks** tab.
2. Highlight the 4 KPI cards: **Export Stream Events**, **Kafka Bridge** (`STANDBY` or **`LIVE`** if `docker-compose.kafka.yml` is running), **Kafka Produced / Consumed**, and **HMAC Webhooks Sent / OK**.
3. Click **`Send Test Stream Event`** and show:
   - The event appearing in **Live Policy Export Stream Events** (real VoltDB alerts carry source **`VOLTDB_EXPORT_CSV`**).
   - **`HMAC OK`** in the **Built-in HMAC Webhook Sink** log (verifying `X-VoltTel-Signature: sha256=...`).
   - Messages arriving in the **Live Kafka Consumer Log** (when Kafka is running).
4. *(Optional Interview Closer — Live 2-Node `kfactor=1` HA Failover):*
   ```bash
   docker compose down -v
   docker compose -f docker-compose.ha.yml up -d
   VOLTDB_CONTAINER=volttel-voltdb-1 ./voltdb/init-db.sh
   VOLTDB_HOSTS=127.0.0.1:21212,127.0.0.1:21213 ./start.sh
   # Keep 5G Rush running in the UI, then kill node 2 mid-stream:
   docker stop volttel-voltdb-2
   ```
   Show **Live Telemetry** continuing smoothly with zero dropped state, then bring the replica back with `docker start volttel-voltdb-2`.

### 3. VoltDB Feature Highlighted
- **Non-Blocking Export Streams (`CREATE STREAM ... EXPORT TO TARGET`)** decoupled from transaction latency.
- **Strict Determinism (`getTransactionTime()`) & Synchronous `kfactor=1` HA Replication.**

### 4. How VoltDB Differentiates Itself
- **vs. Traditional RDBMS (Triggers / Outbox Polling):** Outbox tables require continuous polling queries against hot tables, adding load and index churn; HTTP calls in triggers hold locks and crush throughput. VoltDB's export stream is built natively into the engine with ordered, non-blocking handoff.
- **vs. NoSQL (Async Eventual Replication):** Async replication risks losing acknowledged writes on node crash (RPO > 0). VoltDB replicates **synchronously** across `kfactor=1` nodes using deterministic Java procedures for **zero data loss and instant failover**.

### 5. Code Artifacts Involved
- [voltdb/schema.sql](voltdb/schema.sql) — `CREATE STREAM policy_event_stream EXPORT TO TARGET policy_export (...)`.
- [voltdb/deployment.xml](voltdb/deployment.xml) & [voltdb/deployment-ha.xml](voltdb/deployment-ha.xml) — Rolling CSV export targets.
- [voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java](voltdb/procedures/src/main/java/com/volttel/procs/ReserveQuota.java) — Emits to `policy_event_stream` on `THROTTLE` / `SURCHARGE` / `BLOCK`.
- [src/main/java/com/volttel/service/EventStreamBridge.java](src/main/java/com/volttel/service/EventStreamBridge.java) — Tails export CSVs (including HA `node1`/`node2`), deduplicates by `alert_id`, signs HMAC-SHA256, dispatches webhooks, and auto-activates Kafka Producer/Consumer on `volttel.policy.events`.
- [docker-compose.ha.yml](docker-compose.ha.yml) & [docker-compose.kafka.yml](docker-compose.kafka.yml).

### 6. Benefits Realized
- **Protects Core Latency:** Slow webhooks, network hiccups, or Kafka restarts *never* stall charging transactions.
- **Cryptographic Integrity:** HMAC-SHA256 signatures let downstream receivers verify event authenticity.
- **Zero Data Loss Under Failure (HA):** Synchronous `kfactor=1` replication + determinism keep balances, quotas, and 60s TTL windows 100% consistent across node crashes.
- **Clean Extensibility:** New downstream consumers (SMS, SIEM, analytics, billing) simply subscribe to Kafka or webhooks without touching core charging logic.

---

## Clean Shutdown After the Interview

```bash
# Stop ./start.sh with Ctrl+C, then stop all containers:
docker compose down
docker compose -f docker-compose.ha.yml down
docker compose -f docker-compose.kafka.yml down
```
