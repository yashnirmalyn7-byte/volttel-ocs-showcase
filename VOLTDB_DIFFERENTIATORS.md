# VoltDB vs. Other Databases — Plain-English & Operation-Level Differentiators (Steps 1–8)

Every step below walks through **one concrete real-world scenario with real people**—showing step by step what actually happens inside **Traditional SQL**, **NoSQL + Sidecars**, and **Volt Active Data (VoltDB 15.2.0)**—followed by a compact operation-by-operation reference table and a crisp interview one-liner.

---

## Why the Transaction Models Differ Fundamentally

```mermaid
flowchart LR
    subgraph SQL["Traditional SQL (Many Hops + Locks)"]
        A1["App Server"] <-->|"Hop 1..N: SQL + Results"| D1["DB Thread Pool"]
        D1 --> L1["Shared Lock Manager + B-Tree Latches + MVCC Undo"]
        L1 --> W1["WAL fsync to Disk"]
    end
    subgraph NOSQL["NoSQL + Sidecars (Split State)"]
        A2["App Server"] <-->|"Hop 1: Redis TTL"| R2["Redis Cache"]
        A2 <-->|"Hop 2: Read/Write"| N2["Sharded NoSQL"]
        A2 <-->|"Hop 3: Fraud/Stream"| F2["External Service / Kafka"]
    end
    subgraph VDB["VoltDB (1 Hop, Zero Locks)"]
        A3["Client"] -->|"1 Wire Call"| P3["Single Partition Core (RAM)"]
        P3 -->|"Local Join + Rules + TTL + MV + Stream"| C3["Atomic Commit (Same-Txn Sync to k=1 Replica)"]
    end
```

---

## Step 1 — `5G Rush` (Single-Partition `ReserveQuota` / CCR-I)

### The Real-World Scenario
Suppose **Priya has \$1.00 left** on her prepaid phone plan. On a busy Friday night (100,000+ other customers hitting the network at the same time), two apps on Priya's phone fire requests at the **exact same millisecond**:
- **Request A (YouTube):** *"Give me 5G data worth \$0.70."*
- **Request B (Cloud Photo Backup):** *"Give me 5G data worth \$0.70."*

Obviously, the carrier must approve **one** (\$0.70 deducted, \$0.30 left) and reject/throttle the **other**—and do it fast enough that her video never stutters.

### 1. What Happens in a Traditional RDBMS (PostgreSQL / Oracle / MySQL)
Think of a **cashier running back and forth to a locked filing cabinet** for every customer:
- Both requests land on **separate threads competing for a lock on Priya's row**. Whichever thread grabs the lock first forces the other to sit and wait while the winner ping-pongs back and forth with the app server:
  1. App → DB: `SELECT balance` (Priya = \$1.00)
  2. App → DB: `SELECT tariff` (\$0.70)
  3. App does the math
  4. App → DB: `UPDATE balance = $0.30`
  5. App → DB: `INSERT receipt (CDR)`
  6. App → DB: `COMMIT` (flushes WAL to disk and finally releases the lock)
- Meanwhile, the database has to juggle **buffer pools** (disk pages cached in memory), **B-tree page locks/latches** (protecting shared indexes), and **MVCC undo logs** (keeping temporary "before" snapshots of changed rows).
- **Real-world result:** Priya's money is safe, *but* under heavy Friday-night concurrency, threads pile up waiting on locks and network round-trips—so **`p99` tail latency spikes** and her YouTube video buffers. *(Even if you move logic into PL/SQL stored procedures to cut hops, you still pay for shared locks, latches, buffer pools, and single-primary contention.)*

### 2. What Happens in a NoSQL Database (Cassandra / DynamoDB / MongoDB)
Think of **multiple fast cashiers who don't share an up-to-date notepad**:
- **Eventual consistency risk:** Request A reads \$1.00 from Cashier 1, Request B reads \$1.00 from Cashier 2—both say *"Approved!"* and Priya just spent **\$1.40 out of a \$1.00 balance** (**double-spend**).
- **No easy relational joins:** Pulling tariff prices, cell tower rules, and policy configs requires extra round-trips or stale local caches in app code.
- **Optimistic locking & retries:** If you turn on conditional updates (*"only update if balance is still \$1.00"*), Request B fails, bounces all the way back to the app, re-reads \$0.30, and tries again. Under heavy bursts, retries pile up and burn extra read/write units.

### 3. What Happens in VoltDB (`ReserveQuota`)
Think of **many independent express cashiers, where Priya is always routed to the exact same cashier, and everything sits right on that desk in RAM**:
- **One network hop:** The app sends one tiny call (`ReserveQuota`). No 5-step back-and-forth—the entire Java procedure runs *inside* VoltDB right next to the data.
- **One single-threaded CPU core (zero locks, zero latches):** Because `subscriber_id` always maps to one specific partition thread, Request A and Request B naturally line up in FIFO order and finish in **microseconds**:
  - **YouTube runs first:** reads \$1.00 in RAM, checks the **locally replicated** tariff/tower/policy tables (zero network hop), deducts \$0.70 using integer **micros** (\$0.30 left), writes the active session + CDR receipt, and replies **`GRANTED`**.
  - **Cloud Backup runs microseconds later:** immediately sees \$0.30, sees it's below \$0.70, and cleanly replies **`REJECTED_QUOTA`**.
- **Real-world result:** No lock waits, no double-spends, no retry storms, no external tariff cache—YouTube plays smoothly.

| Operation | Traditional SQL | NoSQL + Sidecars | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Route & read wallet | `BEGIN` + `SELECT FOR UPDATE` (locks + B-tree) | `GetItem` (stale or 2× cost) | **1 hop**, hashed to owning RAM core (**0 locks**) |
| Read tariff, tower, rules | Joins / Redis hop | Separate calls / app cache | **Zero-hop local RAM join** (replicated tables) |
| Rate & deduct | App math + `UPDATE` + undo log | Conditional write + retries | Deterministic **integer micros** on sole thread |
| Write session + CDR + commit | 2 `INSERT`s + WAL `fsync` | `TransactWriteItems` (2PC limits) | Single atomic RAM commit (sync to `k=1` replica) |

**Interview One-Liner:** *"Instead of the app ping-ponging back and forth while threads fight over locks, VoltDB runs the whole transaction as one deterministic Java call on the single RAM partition owning that customer."*

---

## Step 2 — `Burst Storm` (Native `USING TTL 60 SECONDS` Window)

### The Real-World Scenario
Suppose **Marcus's smart delivery tracker (`SUB-1003`)** has a software bug and gets stuck in a retry loop—firing **15 charging requests in 5 seconds**. The carrier must slow him down after 6 requests (`GRANTED_THROTTLED`), pause him after 12 (`BLOCKED_POLICY`), and **automatically give him full 5G speed back** once he stays quiet for 60 seconds.

### 1. What Happens in a Traditional RDBMS
Think of a **store clerk tracking every customer's visits on a paper ledger with permanent ink**:
- Every time Marcus hits the network, the DB has to scan an index counting *"how many rows in the last 60 seconds?"* and append another row.
- Because SQL databases have **no native row expiration**, old rows pile up forever until you run a **janitor cron job** (`DELETE FROM events WHERE ts < NOW() - 60s`).
- While that janitor shreds old rows in bulk, it causes **MVCC bloat, index fragmentation, locks, and `VACUUM` storms**—slowing down completely innocent customers right at peak hour.

### 2. What Happens in NoSQL + Redis Sidecar
Think of **hiring a second person (Redis) just to stand next to the filing cabinet holding a stopwatch**:
- On every request, the app first calls **Redis** (*"increment Marcus's 60-second counter"* — Hop 1).
- Then the app calls **DynamoDB/Cassandra** (*"deduct Marcus's wallet"* — Hop 2).
- **The hidden trap (dual-write drift):** What if Redis increments the counter, then the database call times out? Now Redis thinks Marcus sent a request he wasn't billed for—your two systems **disagree**. Plus, you're paying to operate, monitor, and scale a whole extra Redis cluster.

### 3. What Happens in VoltDB (`usage_window_events`)
Think of **disappearing ink right on the same notepad beside Marcus's wallet**:
- The table literally declares `USING TTL 60 SECONDS ON COLUMN event_ts` and is co-located on `subscriber_id`.
- Inside the **same single-partition call**, VoltDB reads Marcus's last-60s count from RAM, compares it against `BURST_THROTTLE` (`6`) and `BURST_BLOCK` (`12`), updates his wallet, and writes the new timestamp using deterministic `getTransactionTime()`.
- Sixty seconds later, VoltDB **automatically evaporates old rows from RAM**—zero cron jobs, zero `VACUUM` pauses, zero Redis cluster, zero split-brain.

| Operation | Traditional SQL | NoSQL + Redis Sidecar | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Count last 60s | Index scan on growing table | Network hop to **Redis** | Co-located RAM range scan (same core) |
| Update count + wallet | Separate statements/locks | **Dual-write gap** across 2 systems | **1 atomic commit** (both succeed or fail) |
| Delete expired rows | Cron `DELETE` + `VACUUM` cliffs | Separate Redis TTL + slow DB TTL | **Native `TTL 60s`** auto-eviction in RAM |

**Interview One-Liner:** *"VoltDB keeps the 60-second stopwatch and the customer's wallet in the exact same ACID transaction—and erases expired rows automatically with no Redis sidecar or cron cleanup."*

---

## Step 3 — `SIM-Box Wave` (Inline `IMPOSSIBLE_TRAVEL` Fraud Blocking)

### The Real-World Scenario
Suppose **Meera (`SUB-1039`)** legitimately connects in **San Francisco (`US`)** at 2:00:00 PM. At 2:00:02 PM, a scammer using a cloned copy of her SIM connects in **Tokyo (`JP`)** trying to burn expensive international data. You need to **approve San Francisco**, **block Tokyo before handing out a single kilobyte**, and fire a `CRITICAL` fraud alert immediately.

### 1. What Happens in a Traditional RDBMS / Batch Fraud System
Think of **discovering a stolen credit card on tomorrow morning's paper bank statement**:
- Running a cross-country history query inline on every phone request slows down a busy RDBMS with extra index scans and locks—so most carriers ship CDR receipts off to a warehouse/batch job later.
- **Real-world result:** The scammer's Tokyo session gets approved and racks up thousands of dollars in roaming charges *before* the fraud report even notices.

### 2. What Happens in NoSQL + External Fraud Microservice
Think of a **cashier shouting across the street to a security guard before every single sale**:
- Every clean customer has to wait an extra network hop while the app asks an external Fraud API: *"Is Meera allowed right now?"*
- Worse, there's a **race window (time-of-check/time-of-use)**: if the scammer fires 3 fast Tokyo requests at once, all 3 can read *"last seen = US"* before the Fraud API finishes writing back *"BLOCK"*.

### 3. What Happens in VoltDB (`ReserveQuota`)
Think of the **last-country stamp printed right at the top of Meera's card inside the booth**:
- When **San Francisco** runs, the partition thread commits `country_code = 'US'` into Meera's 60s window and replies **`GRANTED`**.
- Two seconds later, **Tokyo** enters the exact same partition thread—guaranteed *not* to overlap with San Francisco. It checks `ORDER BY event_ts DESC LIMIT 1`, instantly sees `US != JP` inside the 60s window, and **before touching her wallet** returns **`BLOCKED_POLICY` (`IMPOSSIBLE_TRAVEL:US->JP`, `$0.00`)**, records `policy_alerts`, and emits to `policy_event_stream` in one indivisible commit.

| Operation | Traditional SQL / Batch | NoSQL + Fraud Service | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Read last country | Skipped inline (done hours later) | Extra hop to external Fraud API | Local RAM lookup inside Batch 1 |
| Catch `US → JP` jump | Caught after money is lost | Race gap lets burst slip through | Serial thread blocks **first** bad request |
| Charge & alert | Retroactive refund/ticket | Separate app-level alert write | **Atomic:** `$0` charged + alert + stream emit |

**Interview One-Liner:** *"Most systems detect SIM cloning after the money is already gone; VoltDB checks location history serially inside the partition and blocks it before granting a single kilobyte."*

---

## Step 4 — `Multi-P Mix` (Cross-Partition `TransferFamilyQuota`)

### The Real-World Scenario
Suppose **Aarav (parent, `SUB-1001`, Partition A)** transfers **\$1.00 and shared data** to **Elena (family member, `SUB-1002`, Partition B)**—at the *exact same millisecond* Elena starts transferring \$0.50 back to Aarav! Both accounts must stay 100% accurate with **no missing money and no deadlock**.

### 1. What Happens in a Traditional RDBMS
Think of **two clerks each holding half of a transfer and waiting forever for the other**:
- Thread 1 locks **Aarav**, then tries to lock **Elena**.
- Thread 2 locks **Elena**, then tries to lock **Aarav**.
- Classic **deadlock**: the database has to kill one transaction, roll it back, and force your app to retry—spiking tail latency right when traffic surges.

### 2. What Happens in NoSQL (DynamoDB / Cassandra)
Think of **mailing a cash envelope and hoping the post office never drops it**:
- Sharded NoSQL databases avoid or heavily penalize transactions across separate shards.
- So engineers end up coding **Saga state machines** in the app: *"Debit Aarav first → send a message to credit Elena → if Elena's step crashes, write a compensating refund note back to Aarav."* Every edge case becomes a bug where money disappears until a nightly reconciliation script patches it.

### 3. What Happens in VoltDB (`TransferFamilyQuota`)
Think of **a traffic controller momentarily pausing Booth A and Booth B together to hand the cash straight across**:
- Because `TransferFamilyQuota` doesn't specify a single `PARTITION ON TABLE` key, VoltDB's coordinator automatically schedules both partitions in **deterministic global order**—so **deadlocks cannot happen**.
- Inside one all-or-nothing commit, VoltDB checks Aarav's wallet & quota, debits Aarav, credits Elena, and writes both matching CDR rows (`-D` and `-C`).
- **And our dashboard stays 100% honest:** the latency chart plots **Single-Partition (cyan)** and **Multi-Partition (purple)** separately so architects can literally see that cross-partition coordination costs more than solo checks!

| Operation | Traditional SQL | NoSQL + Sagas | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Coordinate A & B | 2PL locks on both rows | Multi-step app Saga | Deterministic global ordering |
| Reverse-transfer collision | **Deadlock abort + retry** | Race / stuck Saga | **Zero deadlocks** |
| Failure mid-way | Rollback (costly undo) | Half-applied + manual refund | Atomic all-or-nothing commit |

**Interview One-Liner:** *"Solo checks stay on one core at top speed; rare cross-account transfers get deadlock-free, all-or-nothing ACID—without hand-coding brittle Sagas."*

---

## Step 5 — `Hotspot Skew` (Shared-Nothing Partitioning & `@Statistics TABLE`)

### The Real-World Scenario
Suppose a logistics company signs up **5,000 GPS trucks** under **one single shared account ID (`SUB-1001`)**. Now **95% of all charging requests** slam into Checkout Lane 1, while Lanes 2, 3, and 4 sit practically empty.

### 1. What Happens in a Traditional RDBMS
Think of **one crowded supermarket checkout area where all cashiers share a single register drawer**:
- Even when traffic *is* spread across different customers, threads bump into shared lock managers, buffer-pool latches, and the single WAL append lock. Adding bigger multi-core hardware hits diminishing returns quickly.
- When 95% hits one row, diagnosing *which* key stalled requires digging through lock-wait graphs and `pg_stat_activity`.

### 2. What Happens in NoSQL
Think of **a cloud toll booth that suddenly slams a barrier down when one lane fills up**:
- Hot keys trigger rate-limit throttling errors (e.g., DynamoDB hot-partition limits), forcing engineers into awkward **write-sharding hacks**—splitting `SUB-1001` into `SUB-1001_0` through `SUB-1001_9`, which then forces ugly scatter-gather code just to read a customer's real balance!

### 3. What Happens in VoltDB (`PARTITION TABLE` + `@Statistics TABLE`)
Think of **4 completely independent express lanes with a live overhead scoreboard**:
- When traffic spreads evenly by individual `subscriber_id`, every partition core runs at 100% with zero cross-core contention (**linear scale**).
- When 95% slams `SUB-1001`, requests queue cleanly in FIFO order on that one core (no lock thrashing, and the other 3 cores keep serving everyone else smoothly!).
- Running **`exec @Statistics TABLE, 0;`** immediately reveals exact tuple counts, memory, and skew per partition—so architects spot bad partition keys *before* going to production.

| Operation | Traditional SQL | NoSQL | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Balanced multi-core load | Contends on shared locks/WAL | Scales out (eventual reads) | **Linear scale** across every core |
| 95% on 1 hot key | Pile-up on row lock | Throttling / fake shard suffixes | Clean FIFO queue; other cores unharmed |
| Diagnosing skew | Complex lock flamegraphs | Opaque retry latency spikes | Instant live `@Statistics TABLE, 0` |

**Interview One-Liner:** *"VoltDB scales linearly when traffic spreads cleanly across keys—and its built-in `@Statistics` makes hot-key skew impossible to miss before launch."*

---

## Step 6 — `Roaming Surge` + Live Kill-Switch (`TogglePolicyRule`)

### The Real-World Scenario
Hundreds of subscribers are roaming abroad in **Tokyo, London, Singapore, and São Paulo**, paying a roaming surcharge (**sky-blue** bars). Suddenly, a partner network gets compromised by fraud—so operations hits **`ROAMING_BLOCK`** (or raises a threshold live) and expects **every single server** to obey **immediately**.

### 1. What Happens in a Traditional RDBMS + Config Cache
Think of **putting up a "Closed" sign at headquarters while 20 branch offices only check their email once a minute**:
- Because apps cache rules locally or in Redis for **30–300 seconds** to avoid hitting Postgres constantly, flipping a kill-switch in the DB creates a messy gap: some servers start blocking immediately while others **keep approving expensive roaming calls** until their cache expires!

### 2. What Happens in Eventually Consistent NoSQL
Think of **passing a rumor down a line of replicas**:
- Updates replicate asynchronously across nodes/regions. During the exact emergency window when you need a clean stop, lagging replicas keep reading the *old* rule and leak unauthorized usage.

### 3. What Happens in VoltDB (`TogglePolicyRule`)
Think of **flipping one master breaker switch wired directly to every booth at the same instant**:
- `policy_rules` is a **replicated table**—every partition holds a live copy in RAM.
- `TogglePolicyRule` updates all copies atomically in one coordinated transaction. The **very next charging request** on every core sees **`ROAMING_BLOCK = 1`** (sky-blue snaps straight to red)—zero cache wait, zero rolling restarts, zero half-blocked fleet.

| Operation | SQL + Config Cache | Eventually Consistent NoSQL | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Update rule | Write to primary DB | Write to leader | Atomic update across all partitions |
| Fleet visibility | Wait 30–300s cache TTL | Async gossip lag | **Immediate** on every RAM core |
| Next request | Half allowed / half blocked | Stale replica leaks usage | **Linearizable instant cutover** |

**Interview One-Liner:** *"One click updates the replicated rulebook in every partition's RAM at once—zero cache TTL wait and zero split-brain enforcement."*

---

## Step 7 — Materialized Views & `@AdHoc` SQL (Zero-Lag Analytics)

### The Real-World Scenario
It's **New Year's Eve** inside the carrier's Network Operations Center. Executives and SREs are watching a live wallboard: *"How much revenue have we collected right now? How many calls are blocked? Which cell tower is hottest?"*

### 1. What Happens in a Traditional RDBMS
Think of **telling the cashier to stop serving customers and count every paper receipt in the back room**:
- Live `GROUP BY` queries scan growing tables and steal CPU from paying traffic.
- Standard `REFRESH MATERIALIZED VIEW` commands go stale between refreshes and add heavy periodic spikes.

### 2. What Happens in NoSQL + Streaming Analytics Stack
Think of **running a separate accounting assembly line down the street**:
- Because NoSQL can't run rich SQL aggregations efficiently, teams chain together **Kafka → Flink/Spark → ClickHouse/Snowflake** just to compute live `COUNT(*)` and `SUM(...)`.
- That means more infrastructure bills, lag between OLTP and dashboards, and constant mismatches (*"Why does the dashboard say 9,984 when the DB says 10,000?"*).

### 3. What Happens in VoltDB (Inline Materialized Views)
Think of **a tiny live whiteboard tally right beside the cash register**:
- Every time a transaction commits to `cdr_events`, `policy_alerts`, or `subscribers`, VoltDB **incrementally updates** `mv_decision_stats`, `mv_tower_load`, `mv_alert_summary`, and `mv_subscriber_tier` **inside the exact same transaction**.
- Reading the dashboard is an instant $O(k)$ lookup of tiny summary rows in RAM—zero scans, zero lag, **100% mathematically exact** to the committed state.

| Operation | Traditional SQL | NoSQL + Analytics Stack | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Maintain totals | Stale until `REFRESH` | Kafka → Flink → OLAP lag | **Incremental inside same commit** |
| Serve dashboard read | Heavy `GROUP BY` scan | Queries separate warehouse | Instant **$O(k)$ RAM lookup** |
| Accuracy vs. raw data | Read-replica lag | Eventual mismatch | **Exact to the millisecond** |

**Interview One-Liner:** *"Every write updates the live scoreboard synchronously—so operational dashboards cost almost zero CPU to read and never lag behind truth."*

---

## Step 8 — Export Stream, Kafka, Webhooks & `kfactor=1` HA Failover

### The Real-World Scenario
When Meera's Tokyo SIM-Box alert fires, an SMS gateway needs to text her immediately and security tools need it in Kafka—**even if the SMS tool is slow or temporarily down**. And if an entire VoltDB server crashes right in the middle of peak traffic, **no call drops and not a single penny disappears**.

### 1. What Happens in a Traditional RDBMS (Triggers / Outbox)
Think of **forcing the cashier to hold up the entire line while making an international phone call**:
- Making HTTP calls inside a DB trigger holds row locks open during network timeouts—one slow webhook freezes the whole database.
- Writing to an outbox table requires a second app constantly polling your hot table every second, adding unnecessary wear.
- On a server crash, promoting a standby and reconnecting app pools typically means seconds to minutes of downtime (and potential data loss if WAL replication was async).

### 2. What Happens in NoSQL (App Dual-Writes + Async Replication)
Think of **shouting "Approved!" before your partner writes it down—and mailing the alert separately**:
- **Dual-write loss:** If your app writes to the DB and crashes *before* publishing to Kafka, the fraud alert **vanishes silently** (unless you add a whole Debezium/CDC pipeline).
- **Async failover loss (`RPO > 0`):** If the primary node dies milliseconds after acknowledging a transaction, un-replicated writes are gone forever.

### 3. What Happens in VoltDB (`policy_event_stream` + `kfactor=1` HA)
Think of **dropping a memo into a built-in Outbox tray while a twin clerk performs the exact same steps beside you**:
- **Non-blocking export:** `ReserveQuota` drops the alert into `policy_event_stream` in microseconds and returns to the cell tower immediately. Separately, `EventStreamBridge` tails ordered CSVs, signs **HMAC-SHA256**, dispatches webhooks, and streams to Kafka (`volttel.policy.events`).
- **Deterministic `kfactor=1` HA:** Both primary and standby nodes execute the *exact same deterministic Java procedure* (`getTransactionTime()`, integer micros) **synchronously before replying**. Kill Node 2 mid-stream (`docker stop volttel-voltdb-2`) and Node 1 already holds identical balances, quotas, and 60s TTL windows—**zero downtime, zero lost transactions (`RPO = 0`)**.

| Operation | Traditional SQL | NoSQL + Async | VoltDB 15.2.0 |
| --- | --- | --- | --- |
| Notify external tools | Blocking trigger / polled outbox | App dual-write (loss risk) | Non-blocking **`policy_event_stream`** |
| Standby replication | WAL disk flush / async lag | Async (`RPO > 0` loss risk) | **Sync deterministic** `kfactor=1` |
| Server dies mid-stream | Failover blip / pool reconnect | Election + possible lost writes | **Zero downtime, `RPO = 0`** |

**Interview One-Liner:** *"Slow external tools never touch charging latency, and deterministic synchronous replication means killing a live node loses zero transactions."*

---

## 30-Second Master Summary Table

| Step | Core Transaction | Traditional SQL Bottleneck | NoSQL + Sidecar Bottleneck | VoltDB Architectural Edge |
| --- | --- | --- | --- | --- |
| **1. `5G Rush`** | Single-P `ReserveQuota` | Multi-hop SQL + row locks + WAL | No joins + retry loops on hot wallets | 1 hop, 0 locks, local replicated joins |
| **2. `Burst Storm`** | 60s TTL velocity check | Cron `DELETE` bloat + `VACUUM` spikes | Separate Redis cluster + dual-write drift | Native `TTL 60s` inside RAM, same txn |
| **3. `SIM-Box Wave`** | Inline `US → JP` block | Caught hours later in batch | Race gap with external Fraud API | Serial atomic check → block → emit |
| **4. `Multi-P Mix`** | Cross-P `TransferFamilyQuota` | 2PL deadlocks + lock waits | App-coded Sagas & compensations | Deadlock-free deterministic 2PC ACID |
| **5. `Hotspot Skew`** | 95% load on 1 key | Shared locks limit multi-core | Throttling + fake write-shard hacks | Shared-nothing scale + `@Statistics TABLE` |
| **6. `Roaming Surge`** | Live rule flip (`ROAMING_BLOCK`) | 30–300s stale caches | Lagging replicas see old rule | Atomic update to replicated RAM table |
| **7. Live Views & SQL** | Read NOC totals | Slow scans / stale `REFRESH` | Separate Kafka + Flink + OLAP stack | Synchronous inline MVs, zero lag |
| **8. Streams & HA** | Alert fan-out + kill node 2 | Blocking triggers / slow failover | Dual-write & async data loss (RPO > 0) | Non-blocking export + deterministic `k=1` HA |
