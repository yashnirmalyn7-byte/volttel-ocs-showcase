# VoltTel OCS — Architecture, Process Flow & ER Diagrams

Complete technical guide explaining **every box in the architecture**, **every backend process flow**, and **what kind of VoltDB table/object each entity is** (and why).

---

## 1. Solution Architecture

```mermaid
flowchart LR
    subgraph UI["Web Operations Console (localhost:8090)"]
        DASH["Live Telemetry SVG Charts & Simulator Bar"]
        SCEN["Scenarios & Stress-Test Lab"]
        PARTUI["Partitions & Cluster View"]
        INS["Subscriber & 60s TTL Inspector"]
        SQL["Policy Engine & @AdHoc SQL Lab"]
        STRUI["Streams, Kafka & Webhooks View"]
    end

    subgraph APP["VoltTel Java 21 Backend (volttel-ocs.jar)"]
        MAIN["Main + AppConfig"]
        API["ApiHandler (HTTP/JSON :8090)"]
        SIM["TrafficSimulator (16 Worker Threads)"]
        MET["TelemetryMetrics (60s Ring Buffers)"]
        HYB["HybridOcsEngine"]
        VENG["VoltDbOcsEngine (voltdbclient 16.0.0)"]
        SENG["SimulatedOcsEngine (DEMO_MODE)"]
        BRG["EventStreamBridge (CSV Tailer + HMAC-SHA256)"]
    end

    subgraph VDB["Volt Active Data 15.2.0 Cluster (Docker)"]
        PROCS["8 Deterministic Java Stored Procedures"]
        PART["Partitioned Tables on subscriber_id (P0..P3 or 2-Node k=1 HA)"]
        REP["Replicated Tables (tariff_plans, policy_rules, cell_towers)"]
        MV["4 Inline Materialized Views"]
        EXP["Export Stream (policy_event_stream)"]
        CSV["Rolling CSV Files (voltdb/export/)"]
    end

    subgraph DOWN["Async Downstream Consumers"]
        KAF["Apache Kafka KRaft :9092 (volttel.policy.events)"]
        WH["Built-in Webhook Sink (/api/webhook/sink)"]
    end

    DASH <-->|"REST JSON (1s poll)"| API
    SCEN <--> API
    PARTUI <--> API
    INS <--> API
    SQL <--> API
    STRUI <--> API
    MAIN --> API
    MAIN --> SIM
    MAIN --> BRG
    API --> SIM
    API --> HYB
    API --> MET
    SIM -->|"Async CCR-I & Transfers"| HYB
    SIM -->|"Latency µs + Decision"| MET
    HYB -->|"Primary (:21212 / :21213)"| VENG
    HYB -.->|"Fallback if unreachable"| SENG
    VENG <-->|"Binary Wire Protocol"| PROCS
    PROCS <--> PART
    REP -.->|"Zero-Hop Local Join"| PROCS
    PART -->|"Same-Txn Sync Update"| MV
    PROCS -->|"Off Critical Path"| EXP
    EXP --> CSV
    CSV -->|"Polled every 2s"| BRG
    SENG -.->|"Direct emit in DEMO_MODE"| BRG
    BRG -->|"KafkaProducer / Consumer"| KAF
    BRG -->|"Signed HTTP POST"| WH
```

### What Each Component Does

#### A. Web Operations Console (Zero External CDNs — Offline-Ready)
Served directly from the Java uber-JAR (`src/main/resources/web/`) on **`http://localhost:8090`**. Polls `GET /api/dashboard` every 1 second to refresh all views without page reloads.

| Component | What It Does |
| --- | --- |
| **Live Telemetry SVG Charts & Simulator Bar** | Persistent top bar with Start/Pause toggle, Target TPS slider (`1–150` UI / `1–500` API), and 6 one-click scenarios. Plots rolling 60s stacked TPS/decision bars, separate Single-P vs. Multi-P latency curves, live cell tower load grid, and recent CDR stream. |
| **Scenarios & Stress-Test Lab** | Detailed cards explaining each scenario, baseline traffic mix sliders (roaming %, transfer %, voice %), and a custom async benchmark runner with side-by-side TPS and latency SVG comparison charts. |
| **Partitions & Cluster View** | Displays live deterministic partition hit distribution (`P0–P3`), cluster topology (`kfactor`, live nodes), and raw `@Statistics TABLE, 0` tuple counts and memory allocated per partition. |
| **Subscriber & 60s TTL Inspector** | Lets you pick any subscriber (`SUB-1001`–`SUB-1040`) to inspect balances, active sessions, recent CDRs, and live expiring rows in `usage_window_events` (with countdown bars). Includes manual `Send CCR-I`, `CCR-T`, `Top-Up`, and `Transfer` controls. |
| **Policy Engine & `@AdHoc` SQL Lab** | Live on/off toggle switches **and inline editable threshold inputs (`Save` / `Enter`)** for replicated `policy_rules`, plus an interactive `@AdHoc` SQL console with one-click preset queries (`mv_*`, TTL count, `@Statistics TABLE`). |
| **Streams, Kafka & Webhooks View** | Shows exported alert counts, Kafka bridge status (`STANDBY` / `LIVE`), live produced/consumed counts, HMAC-SHA256–verified webhook deliveries, and a button to fire manual test stream events. |

#### B. VoltTel Java 21 Backend (`src/main/java/com/volttel/`)

| Component | What It Does |
| --- | --- |
| **`Main` & `AppConfig`** | Application entry point. Loads environment / `.env` config (`PORT`, `VOLTDB_HOSTS`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`, `WEBHOOK_URL`, `WEBHOOK_SECRET`, `VOLTDB_EXPORT_DIR`), initializes services, starts HTTP server, and registers graceful shutdown hooks. |
| **`ApiHandler`** | Built-in JDK `HttpServer` serving static dashboard assets and REST JSON endpoints (`/api/dashboard`, `/api/simulator/*`, `/api/benchmark`, `/api/reserve`, `/api/commit`, `/api/transfer`, `/api/topup`, `/api/policy/toggle`, `/api/subscriber`, `/api/sql`, `/api/webhook/sink`, `/api/stream/test`, `/api/cluster/reconnect`). |
| **`TrafficSimulator`** | Scheduled 50ms ticker dispatching work across a 16-thread pool at the target TPS. Runs the 6 automated scenarios (including spreading `Burst Storm` across `SUB-1001`–`1015` at 30 TPS for a smooth green → amber → red ramp), auto-tops up wallets periodically so long demos never stall, and executes custom stress-test benchmarks. |
| **`TelemetryMetrics`** | Lock-free rolling metrics collector keeping 60 one-second buckets and two separate 2,000-sample latency ring buffers (`spRing` for Single-Partition, `mpRing` for Multi-Partition) to compute live `p50`, `p95`, `p99`, averages, decision totals, and partition hit counts. |
| **`HybridOcsEngine`** | Auto-wiring wrapper that tries connecting to live VoltDB on startup (and via `↻ Reconnect`). Uses `VoltDbOcsEngine` when VoltDB is reachable; otherwise falls back cleanly to `SimulatedOcsEngine` and badges the UI **`DEMO_MODE`**. |
| **`VoltDbOcsEngine`** | Connects over VoltDB's binary wire protocol (`voltdbclient 16.0.0`) to one or more nodes (`127.0.0.1:21212`, plus `21213` in 2-node HA mode). Calls stored procedures, reads `@SystemInformation` (version/edition/cluster), reads `@Statistics TABLE, 0`, and runs `@AdHoc` SQL queries. |
| **`SimulatedOcsEngine`** | Thread-safe in-memory preview engine mirroring the exact VoltDB schema, TTL eviction, policy rules, materialized views, and 4-partition hash hints when Docker isn't running. |
| **`EventStreamBridge`** | Async downstream bridge off the transaction critical path. Polls `voltdb/export/` CSVs (including `node1/` and `node2/` HA folders) every 2s, deduplicates by `alert_id`, signs payloads with HMAC-SHA256 (`X-VoltTel-Signature`), POSTs webhooks asynchronously, and auto-activates real Kafka Producer + Consumer when `localhost:9092` is reachable. |

#### C. Volt Active Data 15.2.0 Cluster (Docker)

| Component | What It Does |
| --- | --- |
| **8 Java Stored Procedures** | Compiled to Java 11 bytecode (`voltdb/init-db.sh`) and loaded via `LOAD CLASSES`. Run directly inside VoltDB using deterministic `getTransactionTime()` and integer micros: `ReserveQuota`, `CommitUsage`, `TopUpSubscriber`, `GetSubscriberInspector`, `TransferFamilyQuota`, `TogglePolicyRule`, `GetNetworkSnapshot`, `GetRecentEvents`. |
| **Partitioned Tables (`P0–P3` / `k=1` HA)** | High-volume tables sharded on `BIGINT subscriber_id` so every subscriber's wallet, sessions, CDRs, alerts, and 60s window live co-located on one single-threaded CPU core with zero locks. In `docker-compose.ha.yml`, `kfactor=1` synchronously replicates every partition across 2 nodes. |
| **Replicated Reference Tables** | Small lookup/config tables (`tariff_plans`, `policy_rules`, `cell_towers`) stored in full on every partition site for zero-hop local RAM joins. |
| **4 Inline Materialized Views** | Pre-aggregated views (`mv_decision_stats`, `mv_tower_load`, `mv_alert_summary`, `mv_subscriber_tier`) updated synchronously inside the same transaction as each write—zero read-time scan cost and zero lag. |
| **Export Stream (`policy_event_stream`)** | Durable, non-blocking internal stream emitting policy alerts (`THROTTLE`, `SURCHARGE`, `BLOCK`) to rolling CSV files in `voltdb/export/` (`policy_export` target) without slowing down core charging transactions. |

#### D. Async Downstream Consumers

| Component | What It Does |
| --- | --- |
| **Apache Kafka (KRaft `:9092`)** | Optional container (`docker-compose.kafka.yml`). When running, `EventStreamBridge` auto-detects port `9092`, publishes signed alert JSON to topic `volttel.policy.events`, and consumes it back into the live dashboard log. |
| **Built-in Webhook Sink (`/api/webhook/sink`)** | Receives async HTTP POST deliveries from `EventStreamBridge`, recomputes the HMAC-SHA256 digest using `WEBHOOK_SECRET`, verifies `X-VoltTel-Signature`, and logs **`HMAC OK`** or **`HMAC FAIL`** in the UI. |

---

## 2. Backend Process Flows

### 2A. End-to-End Backend Flow (All 6 Core Processes)

```mermaid
flowchart TD
    START["Trigger: TrafficSimulator, Scenario, Manual UI Button, or TTL Timer"] --> TYPE{"Which Process?"}

    TYPE -->|"1. CCR-I ReserveQuota"| SP1["Hash subscriber_id -> Route to 1 VoltDB Partition Core"]
    SP1 --> SP2["Batch 1: Read subscriber + local cell_towers + policy_rules + 60s TTL window"]
    SP2 --> SP3["Batch 2: Read local tariff_plans + compute integer micros charge"]
    SP3 --> SP4{"Evaluate PCRF Priority Rules"}
    SP4 -->|"ROAMING_BLOCK / IMPOSSIBLE_TRAVEL / BURST_BLOCK"| DEC_B["BLOCKED_POLICY (0 units, $0)"]
    SP4 -->|"Quota or Wallet Insufficient"| DEC_R["REJECTED_QUOTA (0 units, $0)"]
    SP4 -->|"BURST_THROTTLE / LOW_BALANCE_GUARD"| DEC_T["GRANTED_THROTTLED (QoS capped)"]
    SP4 -->|"Foreign Tower"| DEC_S["ROAMING_SURCHARGE (roam bps multiplier)"]
    SP4 -->|"All Clear"| DEC_G["GRANTED (5QI-9 Data / 5QI-1 Voice)"]
    DEC_B --> COM["Single Atomic Commit: update subscribers + insert cdr_events + usage_window_events (+ active_sessions if granted)"]
    DEC_R --> COM
    DEC_T --> COM
    DEC_S --> COM
    DEC_G --> COM
    COM --> MV["Inline MVs updated synchronously inside same commit"]
    MV --> ALT{"Alert Triggered?"}
    ALT -->|"Yes"| EXP["Insert policy_alerts + emit to policy_event_stream"]
    ALT -->|"No"| RET["Return decision + balance + window count + latency µs"]
    EXP --> BRG["EventStreamBridge tails CSV (2s) -> HMAC-SHA256 sign -> Kafka + Webhook POST"]
    EXP --> RET

    TYPE -->|"2. CCR-T CommitUsage"| CMT["Single-Partition: read active_sessions + subscribers -> refund unused units/micros -> close session -> write CDR"]
    CMT --> RET

    TYPE -->|"3. TransferFamilyQuota"| MP["Multi-Partition Coordinator (strict serializable, zero deadlocks) -> read A & B -> debit A + credit B + write 2 CDRs"]
    MP --> MPMET["Record Multi-P latency µs in mpRing"]

    TYPE -->|"4. TogglePolicyRule"| POL["Multi-Partition atomic UPDATE on replicated policy_rules -> visible on every partition next txn"]
    POL --> UIPOLL

    TYPE -->|"5. Native TTL Eviction"| TTL["VoltDB background engine deletes usage_window_events > 60s and cdr_events > 600s (zero cron)"]
    TTL --> HEAL["Burst-throttled subscribers self-heal automatically"]

    RET --> MET["Record Single-P latency µs + decision in TelemetryMetrics"]
    MET --> UIPOLL["Dashboard polls GET /api/dashboard (1s) -> Redraw SVG Charts & Tables"]
    MPMET --> UIPOLL
```

### 2B. Charging Sequence Diagram (`ReserveQuota` CCR-I)

```mermaid
sequenceDiagram
    participant Sim as TrafficSimulator / Client
    participant Eng as VoltDbOcsEngine
    participant Part as VoltDB Partition (subscriber_id)
    participant Stream as policy_event_stream
    participant Bridge as EventStreamBridge

    Sim->>Eng: ReserveQuota(subId, svc, tower, units)
    Eng->>Part: 1 single-partition wire call (zero locks)
    Note over Part: 1. Read subscriber + local replicated tables 2. Query 60s TTL usage_window_events 3. Evaluate PCRF priority rules 4. Deduct wallet micros & quota atomically 5. Insert cdr_events, window, active_sessions 6. Sync-update inline Materialized Views
    Part-->>Eng: Decision + QoS + balance + window count
    Eng-->>Sim: Return latency µs -> TelemetryMetrics
    Part--)Stream: Async emit alert (THROTTLE/SURCHARGE/BLOCK)
    Stream--)Bridge: Tail CSV -> HMAC-SHA256 sign
    Bridge--)Bridge: Async fan-out to Kafka + Webhook Sink
```

### Detailed Explanation of Each Process

| Process | Procedure / Engine | Scope | What It Does Step by Step |
| --- | --- | --- | --- |
| **1. Real-Time Charging & Policy Check (`CCR-I`)** | `ReserveQuota` | **Single-Partition ACID** | Hashes `subscriber_id` to one CPU core. Reads subscriber, local replicated `cell_towers` + `policy_rules`, and the 60s TTL `usage_window_events` (count + last country) in Batch 1; reads local `tariff_plans` in Batch 2; computes exact charge in integer micros; checks rules in strict priority order (`ROAMING_BLOCK` → `IMPOSSIBLE_TRAVEL` → `BURST_BLOCK` → quota/wallet → `BURST_THROTTLE` → `LOW_BALANCE_GUARD` → `ROAMING_SURCHARGE`); updates wallet, quota, `cdr_events`, `usage_window_events`, `active_sessions`, and MVs atomically; emits alert off the critical path if triggered. |
| **2. Session Reconciliation & Refund (`CCR-T`)** | `CommitUsage` | **Single-Partition ACID** | Triggered from the Subscriber Inspector when closing an `ACTIVE` session. Compares actual consumed MB/seconds against what was originally reserved, refunds unused units and micros back to the subscriber's wallet/quota atomically, marks the session `CLOSED`, and writes a reconciliation `CDR`. |
| **3. Family Wallet / Quota Transfer** | `TransferFamilyQuota` | **Multi-Partition ACID** | Atomically transfers wallet micros and data KB from `from_subscriber_id` (Partition A) to `to_subscriber_id` (Partition B). VoltDB coordinates both partitions in deterministic order (**zero deadlocks**). If funds are insufficient, writes a `REJECTED_QUOTA` CDR with zero state change; otherwise debits A, credits B, and writes matching `-D` and `-C` CDR rows. Recorded separately in `mpRing` so the UI plots Single-P vs. Multi-P latency curves honestly. |
| **4. Live Policy Rule Flip / Threshold Edit** | `TogglePolicyRule` | **Multi-Partition Replicated Update** | Updates `enabled` and/or `threshold_value` on one row in `policy_rules`. Because `policy_rules` is replicated on every partition, VoltDB updates all copies atomically—every charging request across the whole cluster obeys the new rule or threshold on the very next transaction with zero cache wait. |
| **5. Automatic Sliding-Window Expiration** | VoltDB Native TTL Engine | **Background (Zero Cron)** | Runs automatically inside VoltDB RAM. Deletes `usage_window_events` rows older than `60 seconds` and `cdr_events` rows older than `600 seconds` based on `event_ts`. Keeps memory bounded and allows burst-blocked subscribers to self-heal automatically with no `DELETE` cron jobs or `VACUUM` spikes. |
| **6. Async Alert Export & Fan-Out** | `policy_event_stream` → `EventStreamBridge` | **Async / Off Critical Path** | Alerts commit into `policy_event_stream` inside RAM in microseconds and roll out to CSV files in `voltdb/export/`. `EventStreamBridge` polls every 2s, deduplicates alerts by `alert_id`, signs each JSON payload with HMAC-SHA256 (`X-VoltTel-Signature`), POSTs to `/api/webhook/sink`, and publishes/consumes via Apache Kafka (`volttel.policy.events`) if running. Slow external systems never stall charging transactions. |
| **7. Wallet Top-Up & Auto-Healing** | `TopUpSubscriber` | **Single-Partition ACID** | Adds wallet micros, data KB, and voice seconds, clears `throttle_kbps`, and resets `status = 'ACTIVE'`. Used both manually from the UI and automatically by `TrafficSimulator` (every 120 events + scenario pre-seeding) so live demos never stall on empty balances. |
| **8. Live Reads & Introspection** | `GetSubscriberInspector`, `GetNetworkSnapshot`, `GetRecentEvents`, `@AdHoc` | **Read Procedures & System Procs** | Powers the 1-second UI polling loop, Subscriber TTL Inspector (exact remaining seconds per row), all 4 inline materialized views in one call, live SQL queries, and `@Statistics TABLE, 0` partition introspection. |

---

## 3. Entity Relationship Diagram & VoltDB Table Types

```mermaid
erDiagram
    TARIFF_PLANS ||--o{ SUBSCRIBERS : "replicated join (plan_id)"
    CELL_TOWERS ||--o{ CDR_EVENTS : "replicated join (tower_id)"
    SUBSCRIBERS ||--o{ ACTIVE_SESSIONS : "co-located (subscriber_id)"
    SUBSCRIBERS ||--o{ CDR_EVENTS : "co-located (subscriber_id)"
    SUBSCRIBERS ||--o{ USAGE_WINDOW_EVENTS : "co-located TTL 60s"
    SUBSCRIBERS ||--o{ POLICY_ALERTS : "co-located (subscriber_id)"

    TARIFF_PLANS {
        varchar plan_id PK
        varchar plan_name
        bigint data_rate_micros_mb
        bigint voice_rate_micros_sec
        int roam_multiplier_bps
        int throttle_kbps
        varchar priority_tier
    }

    POLICY_RULES {
        varchar rule_id PK
        varchar rule_name
        varchar service_type
        varchar condition_type
        bigint threshold_value
        varchar action
        tinyint enabled
    }

    CELL_TOWERS {
        varchar tower_id PK
        varchar region
        varchar country_code
        tinyint is_roaming
        int max_mbps
    }

    SUBSCRIBERS {
        bigint subscriber_id PK
        varchar msisdn
        varchar imsi
        varchar plan_id FK
        bigint wallet_micros
        bigint data_quota_kb
        bigint voice_quota_sec
        varchar status
        varchar last_tower_id
        varchar last_country
        timestamp last_event_ts
    }

    ACTIVE_SESSIONS {
        varchar session_id PK
        bigint subscriber_id PK
        varchar service_type
        varchar tower_id
        bigint reserved_units
        bigint reserved_micros
        varchar state
        varchar qos_class
    }

    CDR_EVENTS {
        varchar event_id PK
        bigint subscriber_id PK
        varchar session_id
        varchar event_type
        varchar service_type
        varchar tower_id
        bigint requested_units
        bigint granted_units
        bigint charge_micros
        varchar decision
        varchar policy_reason
        timestamp event_ts "TTL 600s"
    }

    USAGE_WINDOW_EVENTS {
        bigint subscriber_id
        varchar event_id
        varchar tower_id
        varchar country_code
        varchar service_type
        bigint units
        tinyint is_roaming
        timestamp event_ts "TTL 60s"
    }

    POLICY_ALERTS {
        varchar alert_id PK
        bigint subscriber_id PK
        varchar session_id
        varchar alert_type
        varchar severity
        varchar action
        varchar tower_id
        varchar country_code
        varchar details
        timestamp created_ts
    }

    POLICY_EVENT_STREAM {
        varchar alert_id
        bigint subscriber_id
        varchar session_id
        varchar alert_type
        varchar severity
        varchar action
        varchar tower_id
        varchar country_code
        varchar details
        timestamp created_ts
    }
```

### What Kind of Table / Object Each Entity Is (And Why)

#### Core Base Tables

| Entity | VoltDB Object Type | Partition Key / TTL | Purpose & Why This Type Was Chosen |
| --- | --- | --- | --- |
| **`tariff_plans`** | **Replicated Table** (full copy on every partition) | None (replicated) | Stores pricing rates in integer micros, roaming multiplier bps, and throttle speeds. Read-heavy, rarely updated—replicated so `ReserveQuota` joins pricing locally in RAM with **zero network hops**. |
| **`policy_rules`** | **Replicated Table** (full copy on every partition) | None (replicated) | Stores PCRF rules (`BURST_THROTTLE`, `BURST_BLOCK`, `IMPOSSIBLE_TRAVEL`, `ROAMING_SURCHARGE`, `ROAMING_BLOCK`, `LOW_BALANCE_GUARD`). Replicated so reads cost zero network hops, and updates via `TogglePolicyRule` propagate atomically to every partition immediately. |
| **`cell_towers`** | **Replicated Table** (full copy on every partition) | None (replicated) | Stores home (`US`) and international roaming (`JP`, `UK`, `SG`, `BR`) tower metadata. Replicated for instant local lookups of `country_code` and `is_roaming` inside every charging call. |
| **`subscribers`** | **Partitioned Table** | `subscriber_id` (`BIGINT`) | Master account state: wallet balance (micros), data/voice quotas, status, throttle speed, and last tower/country. High-cardinality sharding spreads load evenly across CPU cores so every subscriber executes serially with zero locks. |
| **`active_sessions`** | **Partitioned Table** (co-located) | `subscriber_id` (`BIGINT`) · PK `(subscriber_id, session_id)` | Tracks open Diameter charging sessions (`reserved_units`, `reserved_micros`, `qos_class`, `state`). Co-located on `subscriber_id` so `ReserveQuota` (`CCR-I`) and `CommitUsage` (`CCR-T`) never cross partitions. |
| **`cdr_events`** | **Partitioned Table + Native TTL** (co-located) | `subscriber_id` (`BIGINT`) · PK `(subscriber_id, event_id)` · **`TTL 600s`** on `event_ts` | Hot Call Detail Record (receipt) buffer for the last 10 minutes. Co-located for single-partition inserts; native 600s TTL caps in-memory growth automatically while feeding live dashboards and `mv_decision_stats` / `mv_tower_load`. |
| **`usage_window_events`** | **Partitioned Table + Native TTL** (co-located, append-only) | `subscriber_id` (`BIGINT`) · Indexed `(subscriber_id, event_ts)` · **`TTL 60s`** on `event_ts` | Rolling 60-second telemetry buffer powering burst velocity and impossible-travel detection. Co-located with `subscribers` so checks and wallet deductions commit atomically; 60s TTL erases expired rows automatically with zero cron jobs or Redis sidecar. |
| **`policy_alerts`** | **Partitioned Table** (co-located) | `subscriber_id` (`BIGINT`) · PK `(subscriber_id, alert_id)` | Durable record of every `THROTTLE`, `SURCHARGE`, or `BLOCK` policy alert triggered for a subscriber. Co-located so alert creation stays inside the exact same single-partition transaction. |

#### Derived Analytics & Streaming Objects

| Entity | VoltDB Object Type | Source Table | Purpose & Why This Type Was Chosen |
| --- | --- | --- | --- |
| **`mv_decision_stats`** | **Inline Materialized View** | `cdr_events` | Incrementally maintains `event_count`, `total_charge_micros`, and `total_granted_units` grouped by `(decision, service_type)`. Updated synchronously inside every commit for zero-lag KPI cards. |
| **`mv_tower_load`** | **Inline Materialized View** | `cdr_events` | Incrementally maintains `event_count`, `total_units`, and `total_charge_micros` grouped by `(tower_id, country_code)`. Powers the Live Cell Tower Load Grid in $O(k)$ time with zero table scans. |
| **`mv_alert_summary`** | **Inline Materialized View** | `policy_alerts` | Incrementally maintains `alert_count` grouped by `(alert_type, severity, action)`. Gives ops instant visibility into top active fraud/policy triggers. |
| **`mv_subscriber_tier`** | **Inline Materialized View** | `subscribers` | Incrementally maintains `sub_count`, `total_wallet_micros`, and `total_used_data_kb` grouped by `(plan_id, status)`. Live revenue and subscriber-health rollup by tariff tier. |
| **`policy_event_stream`** | **Export Stream** (`EXPORT TO TARGET policy_export`) | Written by `ReserveQuota` | Append-only outbound stream (not queried directly like a table). Decouples slow external Kafka/webhook I/O from charging latency by handing ordered rows off to rolling CSV files in `voltdb/export/`. |
