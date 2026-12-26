# VoltTel OCS — 25-Minute Word-for-Word Interview Demo Script

Read this out loud twice and you will own the entire 25-minute demo without guessing what to click or what to say next.

- **Target pace:** ~130 words/minute (calm, confident, pausing briefly while charts move).
- **Legend:**
  - **`[DO]`** = Exact action to take on screen.
  - **`[SAY]`** = Exact words to speak (natural, conversational, easy to memorize).
  - **`[KEY]`** = 3-word memory anchor if you want to improvise instead of reading verbatim.

> **Before you share your screen (2 minutes prior):**
> - Docker running with `volttel-voltdb` healthy, `./start.sh` running at **http://localhost:8090** (green badge: `VOLTDB_LIVE · 15.2.0 Developer Edition`).
> - Optional: Kafka running (`docker compose -f docker-compose.kafka.yml up -d`).
> - Set `BURST_THROTTLE = 40` and `BURST_BLOCK = 80` in **Policy Engine & SQL Lab** (we'll dial them down for Step 2—or leave at `6 / 12` if you want `Burst Storm` to stay instant). Keeping a mental note of your exact values makes Step 2 and Step 6 super smooth!

---

## 0:00 – 2:30 (2.5 min) — Opening, Problem Framing & Architecture

**`[DO]`** Keep **http://localhost:8090** open on the **Live Telemetry** tab. Hover briefly near the green **`VOLTDB_LIVE · 15.2.0 Developer Edition`** badge.

**`[SAY]`**
> "Hi everyone — thanks again for having me back for the second round.
>
> In my first interview, I built a FinTech payments showcase called VoltPay where I triggered transactions manually one at a time. For this round, I wanted to go a level deeper—both on the domain and on the automation.
>
> So I built **VoltTel OCS**, which stands for **Online Charging System**—one of VoltDB's classic flagship workloads in 5G telecom. Even if you strip away the telecom terminology, the problem is super straightforward: think of a mobile carrier like AT&T, Verizon, or Jio during a busy evening commute. Millions of phones are watching video, making voice calls, and traveling across countries at the exact same second.
>
> Before a cell tower lets your phone stream the next few megabytes of data, it has to ask the carrier's billing brain three things in just a few milliseconds: *Is this subscriber active and do they have enough balance? How much does their plan charge per megabyte right now? And is there any abnormal activity—like a burst attack or a cloned SIM—happening on this account?*
>
> That's hard for traditional databases. Standard SQL databases run into lock contention and multiple network round-trips under that kind of concurrency. Sharded NoSQL systems scale out writes, sure, but usually give up joins, strict consistency, or sliding-window checks—so teams end up bolting on Redis, Kafka, Flink, and custom retry logic just to keep balances accurate.
>
> What you're looking at here is a live, **automated** operations console backed by **Volt Active Data 15.2.0** running locally in Docker—you can see the green **`VOLTDB_LIVE`** badge in the top right showing **1 node and 4 partitions**. Notice the simulator strip at the top: instead of clicking one payment at a time, I built a Java traffic simulator with six one-click scenarios so we can watch real traffic, real latency percentiles, real partition distribution, and live policy flips in real time.
>
> Let's walk through eight quick steps—each one highlights a specific VoltDB capability, how it executes inside the database, and why other databases struggle with the same scenario."

**`[KEY]`** *Evolution from v1 → Real-time prepaid check → Live `VOLTDB_LIVE` 4-partition badge.*

---

## 2:30 – 5:30 (3 min) — Step 1: `5G Rush` (Single-Partition ACID & Replicated Joins)

**`[DO]`** Stay on **Live Telemetry**. Click **`5G Rush`** in the **QUICK SCENARIOS** bar. Wait 10–15 seconds while the chart fills green. Point to:
1. Green **`GRANTED`** bars in the **Rolling 60s Throughput & Decisions** chart.
2. **Single-Partition Latency** KPI (`p50` / `p99`).
3. **Live Cell Tower Load Grid** (4 home US towers climbing evenly).
4. **Real-Time CDR Stream** table ticking below.

**`[SAY]`**
> "Let's start with our baseline: I'm clicking **`5G Rush`**.
>
> In the real world, this is normal evening traffic across 40 subscribers and four US home cell towers—San Francisco, Seattle, New York, and Austin. Every row streaming into this CDR table at the bottom—`CCR-I`, which stands for Credit-Control-Request Initial—is basically a phone asking permission to use a small slice of data or voice. You'll see labels like `5QI-9` for standard internet data and `5QI-1` for priority voice calls.
>
> Every single bar on the chart is green **`GRANTED`**, the four home towers are climbing evenly, and look at the **Single-Partition Latency** card—we're staying in very tight, predictable single-digit milliseconds even running under Docker emulation on my laptop.
>
> Here's what's happening **under the hood** in VoltDB on every single request. All of this runs inside one Java stored procedure called **`ReserveQuota`**, partitioned on `BIGINT subscriber_id`. So:
> - First, there is just **one network hop**. The client hashes `subscriber_id` and sends the request straight to the exact partition core that owns that customer.
> - Second, that partition core reads the subscriber's wallet with **zero locks and zero latches**, because in VoltDB each partition is single-threaded—no other thread can touch that customer at the same time.
> - Third, tables like `tariff_plans`, `policy_rules`, and `cell_towers` are **replicated**—meaning every single partition holds a full local copy in RAM. So joining the customer to their pricing plan and tower metadata is a **zero-hop local RAM lookup**.
> - Fourth, it computes the charge using **integer micros**—one dollar equals one million micros—so there's zero floating-point rounding drift.
> - And finally, it deducts the balance, creates the active session, and writes the receipt into `cdr_events` in one atomic commit.
>
> Now compare that to **PostgreSQL or Oracle**: your app would send `BEGIN`, run `SELECT ... FOR UPDATE` to grab a row lock, traverse B-trees, join three tables or call Redis for tariffs, compute the charge in app code, send `UPDATE`, send two `INSERT`s, and `COMMIT` with a disk `fsync`. That's 7 or 8 round-trips plus lock contention right on the hot path.
>
> Compare it to **NoSQL like DynamoDB or Cassandra**: horizontal sharding is fast, but you lose relational joins across tariffs and rules, and concurrent wallet deductions force optimistic retries or eventual consistency—risking a double-spend. VoltDB gives us NoSQL-like partitioned speed with full relational joins and strict ACID in one call."

**`[KEY]`** *1 hop + 0 locks + local replicated joins + integer micros.*

---

## 5:30 – 8:30 (3 min) — Step 2: `Burst Storm` (Native `USING TTL 60 SECONDS`)

**`[DO]`** Click **`Burst Storm`** in the **QUICK SCENARIOS** bar. *(If you raised `BURST_THROTTLE`/`BURST_BLOCK` earlier to `40/80`, lower them quickly to `6/12` in **Policy Engine & SQL Lab** first, then click `Burst Storm`.)* Wait ~6–8 seconds on **Live Telemetry** so the chart goes green → **amber (`GRANTED_THROTTLED`)** → **red (`BLOCKED_POLICY`)**. Then click **Subscriber & TTL Inspector** → pick **`SUB-1001` (Aarav Mehta)**. Point to the **countdown bars (`Xs left`)** on the left.

**`[SAY]`**
> "Now let's simulate something carriers deal with constantly: **`Burst Storm`**.
>
> Picture a buggy IoT sensor stuck in a retry loop, or a rogue app hammering a single cell tower with dozens of requests in a few seconds. You can't let one noisy device degrade signal for everyone else. So the carrier enforces a rolling 60-second speed limit: up to the throttle threshold, full speed (`GRANTED`). Above it, we slow the user down automatically—you see **amber `GRANTED_THROTTLED`** bars appearing. Above the block threshold, we temporarily cut them off—those are the **red `BLOCKED_POLICY`** bars.
>
> Notice the **60s TTL Window Rows** KPI climbing. Let's click into **Subscriber & TTL Inspector** for **`SUB-1001`**.
>
> On the left, look at `usage_window_events`—every row literally has a **live countdown bar** ticking down from 60 seconds. Once that user calms down and 60 seconds pass, those rows **disappear automatically** and Aarav is right back at full 5G speed—no manual reset, no customer support ticket.
>
> In VoltDB, that entire mechanism is one line in `schema.sql`: **`USING TTL 60 SECONDS ON COLUMN event_ts`**. Because `usage_window_events` is also partitioned on `subscriber_id`, it lives **co-located in RAM right beside the wallet**. When `ReserveQuota` runs, it checks the 60-second count, updates the wallet, and inserts the new timestamp inside **the exact same atomic transaction** using VoltDB's deterministic `getTransactionTime()`.
>
> Why does that matter compared to other databases?
> - **Traditional SQL** has no native row TTL. Teams write cron jobs running `DELETE FROM events WHERE ts < NOW() - 60s`. That triggers MVCC bloat, `VACUUM` storms, and periodic `p99` latency cliffs right during peak load.
> - **NoSQL + Redis:** Teams almost always bolt **Redis** next to DynamoDB or MongoDB just to hold 60-second expiring counters. Now you're paying for and operating a second distributed cluster, adding an extra network hop on every request, and creating a **dual-write gap**: if Redis increments and the DB write times out, your rate limit and billing balance drift out of sync.
>
> With VoltDB, it's like using disappearing ink on the log sheet sitting right inside the same booth as the wallet. Bounded RAM, zero Redis cluster, zero cleanup cron, and zero drift."

**`[KEY]`** *No cron `DELETE` + No Redis sidecar + Same-txn window & wallet.*

---

## 8:30 – 11:30 (3 min) — Step 3: `SIM-Box Wave` + Surgical `US → JP` Proof

**`[DO]`** Click **`SIM-Box Wave`** briefly (~6–8 seconds) on **Live Telemetry** to show red **`BLOCKED_POLICY`** bars, foreign towers lighting up, and `IMPOSSIBLE_TRAVEL:US->JP` in the CDR table.
Then click **`■ Stop`** so traffic stops. Open **Subscriber & TTL Inspector** → pick a quiet subscriber with **`0 rows`** in the TTL window (e.g., **`SUB-1039 · Meera Joshi`**).
1. Select **`US-WEST-01 (Home US)`** → click **`Send CCR-I`**. (Show **`GRANTED`**!)
2. Immediately switch to **`JP-TOK-01 (Roam JP)`** → click **`Send CCR-I`**. (Show **`BLOCKED_POLICY · IMPOSSIBLE_TRAVEL:US->JP · $0.00`**!)
Point to both rows side by side in **Recent Subscriber CDRs**.

**`[SAY]`**
> "Next up is one of the most expensive problems in telecom: **SIM cloning and SIM-Box fraud**. I'm clicking **`SIM-Box Wave`**.
>
> Watch the amber-bordered international towers light up—Tokyo, London, Singapore, São Paulo. What's happening here is the same SIM identity (`IMSI`) connects to San Francisco, and two seconds later pops up in Tokyo. No human can cross the Pacific in two seconds—that means someone cloned the SIM or hijacked it in a gray-market SIM-Box to resell international calls.
>
> Notice in the CDR stream table: **`BLOCKED_POLICY`**, reason **`IMPOSSIBLE_TRAVEL:US->JP`**, and **`$0.00` charged**.
>
> Let me stop the wave for a second and show you the cleanest possible proof on a single fresh subscriber—let's pick **`SUB-1039`**, who currently has **`0 rows`** in her 60-second window.
> - First, I send a charging request from her legitimate home tower, **`US-WEST-01`**… and you see **`GRANTED`**, charged normally.
> - Now, just two seconds later, I switch the tower to **`JP-TOK-01`** and click **`Send CCR-I`**… immediately **`BLOCKED_POLICY`**, **`IMPOSSIBLE_TRAVEL:US->JP`**, **`0` units granted, `$0.00` charged**.
>
> Look at **Recent Subscriber CDRs** right at the bottom: **allowed in the US first, blocked in Tokyo second—side by side on the exact same screen.**
>
> Internally, `ReserveQuota` fetches `ORDER BY event_ts DESC LIMIT 1` from `usage_window_events` right out of local RAM during Batch 1. Because VoltDB executes single-partition calls serially, Request 1 (`US`) is guaranteed to commit *before* Request 2 (`JP`) even begins reading. If the country changed inside the 60-second TTL window, it blocks, skips the wallet deduction, inserts a `CRITICAL` row into `policy_alerts`, and emits to `policy_event_stream`—all in one atomic step.
>
> Compare that to **batch fraud detection on a traditional SQL warehouse**: you find out hours later on a report, after thousands of dollars in roaming charges are already lost.
> Compare it to **NoSQL + an external Fraud microservice**: now every clean request pays an extra network hop to ask the fraud API, *and* you have a classic time-of-check/time-of-use race—three rapid attack requests can all read 'last country = US' before the fraud service writes back 'BLOCK'. VoltDB stops the very first bad request inline before a single kilobyte leaks."

**`[KEY]`** *Automated wave → Fresh `SUB-1039` `US` then `JP` → Inline atomic block before money leaks.*

---

## 11:30 – 14:30 (3 min) — Step 4: `Multi-P Mix` (Multi-Partition ACID & Latency Split)

**`[DO]`** Click the **Live Telemetry** tab. Click **`Multi-P Mix`** in the **QUICK SCENARIOS** bar. Wait ~8–10 seconds so both curves clearly appear on the **Single-Partition vs Multi-Partition Latency (ms)** line chart. Point to:
1. Cyan **Single-Partition Latency** card vs. Purple **Multi-Partition Latency** card.
2. **Purple line riding above cyan line** on the latency chart.
3. Matching **`TRANSFER` / `WALLET`** debit (`-D`) and credit (`-C`) rows in the CDR table.

**`[SAY]`**
> "So far everything we ran stayed inside **one single partition**. Now let's be honest architects and ask: *What happens when a transaction genuinely has to touch two different partitions?*
>
> I'm clicking **`Multi-P Mix`**. In real life, think of a **family mobile plan**—a parent on Partition A transferring `$1.00` and shared data to their teenager on Partition B while both phones stay active. This scenario mixes **50% cross-partition `TransferFamilyQuota` transfers** right alongside **50% single-partition `ReserveQuota` calls**.
>
> Look right at the **Single-Partition vs Multi-Partition Latency** chart. The **cyan line** is our solo single-partition checks—fast and flat. The **purple line** is our cross-partition transfers—clearly higher because two partitions have to coordinate together! You see the exact same split in the KPI cards above with separate **`p50` and `p99`** percentiles.
>
> And look down at the CDR table: you can see exact debit/credit pairs labeled **`TRANSFER / WALLET`**—`MULTI_PART_DEBIT` on one account, `MULTI_PART_CREDIT` on the other.
>
> How does VoltDB handle this internally? `TransferFamilyQuota` simply omits the `PARTITION ON TABLE` clause in `schema.sql`. VoltDB automatically appoints a multi-partition coordinator, orders the transaction deterministically across both partitions, verifies the source has enough wallet and quota, debits A, credits B, and writes both CDR rows atomically.
>
> Compare that to **PostgreSQL or Oracle**: row locks across two accounts can trigger **deadlocks**—if A sends to B at the exact same millisecond B sends to A, both transactions lock each other and one aborts. VoltDB orders transactions deterministically, so **deadlocks cannot happen**.
> Compare it to **NoSQL (DynamoDB / Cassandra)**: cross-shard ACID is either avoided or expensive, pushing developers into building brittle **Saga state machines**—debit A, hope B succeeds, otherwise run a compensating refund and pray nothing crashes mid-way.
>
> VoltDB gives you both worlds honestly: blazing single-partition speed for hot paths, deadlock-free multi-partition ACID when you truly need it, and transparent metrics so you always know the cost of crossing partitions."

**`[KEY]`** *Purple > Cyan latency split + zero deadlocks + no hand-coded Sagas.*

---

## 14:30 – 17:30 (3 min) — Step 5: `Hotspot Skew` & Stress-Test Lab

**`[DO]`** Click **`Hotspot Skew`** in the **QUICK SCENARIOS** bar. Immediately switch to the **Partitions & Cluster** tab and watch **Live Partition Hit Distribution** (`P0–P3`) skew sharply onto one bar. Scroll briefly to **`@Statistics TABLE` Partition Tuple Counts**.
Then switch to **Scenarios & Stress Test** and run **two quick benchmarks** back to back (toggle `BURST_BLOCK` off first or raise to `80` if you want pure green counts):
- **Run 1:** Label = `Balanced 4P`, Requests = `300`, Concurrency = `12`, MP% = `0`, HotKey% = `0` → **`Run Benchmark`**.
- **Run 2:** Label = `HotKey 95%`, Requests = `300`, Concurrency = `12`, MP% = `0`, HotKey% = `95` → **`Run Benchmark`**.
Point to the **TPS bar chart** and **`Partition Split`** column.

**`[SAY]`**
> "Since we just talked about partitioning, let's show what happens when a **partition key goes wrong**—I'm clicking **`Hotspot Skew`** and jumping to the **Partitions & Cluster** tab.
>
> Imagine a corporate fleet customer accidentally puts 5,000 GPS trucks under **one single `subscriber_id`** (`SUB-1001`). Suddenly **95% of traffic pours into one checkout lane**, while the other three lanes sit nearly empty! You can literally watch one partition bar shoot up while its three siblings stay flat.
>
> Right below, this **`@Statistics TABLE`** panel pulls live internal VoltDB metadata—exact tuple counts and allocated memory per table per partition. Nothing is hidden behind a black box.
>
> Let's quantify it in the **Scenarios & Stress Test** tab. I'll run two quick async benchmarks:
> - First, **`Balanced 4P`** — 300 requests, 12 concurrent threads, **0% hot-key skew**. Watch the **Partition Split** column spread evenly across all four partitions.
> - Next, **`HotKey 95%`** — exact same 300 requests and 12 threads, **95% pinned to `SUB-1001`**. Look at the **Partition Split** piled onto one partition and compare the throughput bar chart side by side.
>
> In a **traditional SQL database**, even balanced traffic bumps into shared lock managers, buffer-pool latches, and WAL append locks—adding more cores hits diminishing returns quickly.
> In **NoSQL**, hot keys trigger throttling errors and force teams into ugly 'write-sharding' hacks—like splitting one account into `key_0` through `key_9`, which complicates simple balance queries.
>
> VoltDB's shared-nothing model scales **linearly** when you pick a natural high-cardinality key like `subscriber_id`—and gives you `@Statistics TABLE` out of the box so you catch skew *before* production launch, not during an outage."

**`[KEY]`** *1 skewed bar vs 4 balanced + side-by-side benchmark + `@Statistics TABLE`.*

---

## 17:30 – 20:00 (2.5 min) — Step 6: `Roaming Surge` & Live Policy Rule Flip

**`[DO]`** Click **`Roaming Surge`** in the **QUICK SCENARIOS** bar. Show **sky-blue (`ROAMING_SURCHARGE`)** bars on **Live Telemetry** briefly (if `IMPOSSIBLE_TRAVEL` or tight burst rules make it red, mention that or toggle them off for pure blue).
Switch to **Policy Engine & SQL Lab** → flip **ON** **`ROAMING_BLOCK`**. *(Also point out your editable inline threshold input + `Save` button!)*
Jump straight back to **Live Telemetry** — watch traffic snap from **sky-blue → red (`ROAMING_BLOCK`)**. Flip **`ROAMING_BLOCK`** back **OFF** to watch blue resume.

**`[SAY]`**
> "Now let's look at operational agility with **`Roaming Surge`**.
>
> Right now, customers are traveling abroad in Tokyo, London, Singapore, and São Paulo. Because we're using foreign partner towers, VoltDB applies each plan's roaming multiplier—those **sky-blue `ROAMING_SURCHARGE`** bars.
>
> Now imagine a partner outage or roaming fraud spike hits, and operations needs to throw the emergency **Global Roaming Kill-Switch**—or tune a rate-limit threshold live. Let's jump to **Policy Engine & SQL Lab**.
>
> Notice every rule card here has both a live toggle **and** an editable threshold input with a `Save` button—so ops can change thresholds like `BURST_THROTTLE` right in the UI without touching code or redeploying. I'll flip **`ROAMING_BLOCK`** **ON**…
>
> Now let's jump right back to **Live Telemetry** — instantly, **sky-blue flips to red `BLOCKED_POLICY` (`ROAMING_BLOCK`)**! No waiting, no restarts. And if I flip it back **OFF**, roaming resumes immediately.
>
> Why? Because `policy_rules` is a **replicated table**. When `TogglePolicyRule` executes, VoltDB updates the copy sitting inside **every partition's RAM atomically**. The very next charging transaction on every core observes the new rule—zero propagation lag.
>
> Compare that to **SQL + Redis/config caches**: apps typically cache rules for 30 to 300 seconds to avoid hammering Postgres. During that window, half your servers block roaming while the other half keep approving expensive calls!
> Compare it to **eventually consistent NoSQL**: lagging replicas briefly enforce stale rules right when you need a clean emergency cutover.
>
> Here you get linearizable cluster-wide rule flips with zero read-time network cost."

**`[KEY]`** *Sky-blue → flip `ROAMING_BLOCK` → instant red → replicated RAM table.*

---

## 20:00 – 22:00 (2 min) — Step 7: Inline Materialized Views & `@AdHoc` SQL Lab

**`[DO]`** Click the **Policy Engine & SQL Lab** tab → scroll to **Live `@AdHoc` SQL Inspector**. Click the preset pills one by one, calling out row counts and ms latency:
1. **`mv_decision_stats`**
2. **`mv_tower_load`**
3. **`mv_alert_summary`**
4. **`mv_subscriber_tier`**
5. **`TTL count`**
6. **`@Statistics TABLE`**

**`[SAY]`**
> "While we're on this tab, let's scroll down to the **Live `@AdHoc` SQL Inspector**.
>
> Imagine a telecom Network Operations Center wallboard on New Year's Eve. Ops needs live answers *right now*: how much revenue have we charged, how many requests are blocked, which tower is hottest, and which alert type is firing most?
>
> Notice these four `mv_*` pills: **`mv_decision_stats`**, **`mv_tower_load`**, **`mv_alert_summary`**, and **`mv_subscriber_tier`**. Every time I click one, notice the response time—just milliseconds, zero scan lag.
>
> Those aren't live `GROUP BY` scans over raw history—they're **synchronous inline materialized views**. Inside the exact same transaction that writes a CDR or policy alert, VoltDB incrementally updates the summary rows in RAM.
>
> Look at the difference:
> - **Traditional SQL** either runs expensive `GROUP BY` scans that starve live customer traffic, or uses `REFRESH MATERIALIZED VIEW`, which goes stale between refreshes.
> - **NoSQL** forces you to stand up a separate **Kafka → Flink/Spark → ClickHouse or Snowflake** pipeline just to compute real-time counts and sums—more servers, more lag, and numbers that rarely match OLTP truth to the exact second.
>
> Here, the cash register updates the live scoreboard on every sale. And clicking **`TTL count`** or **`@Statistics TABLE`** lets SREs inspect exact live database state with standard SQL anytime."

**`[KEY]`** *Click 6 SQL presets → Same-txn incremental MVs → Zero ETL lag.*

---

## 22:00 – 24:00 (2 min) — Step 8: Export Stream, Kafka, HMAC Webhooks & `kfactor=1` HA

**`[DO]`** Click the **Streams, Kafka & Webhooks** tab. Point to the 4 KPI cards (Export Stream Events, Kafka Bridge status, Produced/Consumed, HMAC Webhooks Sent/OK). Click **`Send Test Stream Event`** and point to **`HMAC OK`** in the **Built-in HMAC Webhook Sink** log (and Kafka Consumer Log if Kafka is running). Briefly mention the 2-node `kfactor=1` HA commands on the **Partitions & Cluster** tab if asked.

**`[SAY]`**
> "Our final step is how VoltDB talks to the outside world—and how it survives hardware failures.
>
> Whenever a throttle, roaming surcharge, or critical fraud block happens, other teams need to know: an SMS gateway might text the customer, or SIEM and analytics teams might subscribe via Kafka.
>
> The danger is latency: **external systems can be slow or temporarily down**. If a charging database waited for an HTTP webhook or Kafka broker before replying to a cell tower, every call would stall.
>
> Instead, VoltDB writes the alert into an internal **export stream** (`policy_event_stream`) in microseconds and finishes the transaction immediately. Separately, my background **`EventStreamBridge`** tails the ordered rolling export CSVs, signs every payload with **HMAC-SHA256** (`X-VoltTel-Signature`), dispatches webhooks asynchronously to `/api/webhook/sink`, and automatically activates a real **Kafka Producer and Consumer** on `volttel.policy.events` whenever the Kafka container is up. Let me click **`Send Test Stream Event`** — you see it land instantly with **`HMAC OK`**.
>
> Compare that to **traditional SQL**: HTTP calls inside triggers hold row locks and kill throughput; polling an outbox table constantly adds background churn on hot tables. Compare it to **NoSQL app-level dual-writes**: if the app crashes after writing the DB but before publishing to Kafka, the event vanishes.
>
> And one last critical point on **High Availability**: every single stored procedure here is **strictly deterministic**—using `getTransactionTime()`, integer micros, and deterministic `ORDER BY` clauses. When you run the included **`docker-compose.ha.yml`** 2-node **`kfactor=1`** cluster, both nodes execute the exact same procedure synchronously before acknowledging the write. If you run `docker stop volttel-voltdb-2` right in the middle of `5G Rush`, the surviving node already holds the exact same balances, quotas, and 60-second TTL windows—**zero downtime and zero data loss (`RPO = 0`)**."

**`[KEY]`** *Non-blocking export stream + HMAC OK + Kafka + Deterministic `k=1` HA.*

---

## 24:00 – 25:00 (1 min) — Wrap-Up & Transition to Q&A

**`[DO]`** Click back to **Live Telemetry** (clean visual backdrop for Q&A!).

**`[SAY]`**
> "So to wrap up in one sentence: **VoltTel OCS** takes a real 5G charging workload—where traditional SQL hits lock walls and NoSQL forces a sprawl of Redis, Fraud APIs, Sagas, and Flink jobs—and handles **charging, local joins, 60-second TTL windows, inline fraud blocking, cross-partition transfers, live policy flips, zero-lag materialized views, async streaming, and deterministic `kfactor=1` HA** inside one consistent engine.
>
> Everything we just showed is running live on VoltDB 15.2.0, and the repo is up on GitHub with architecture diagrams and Docker Compose files for single-node, 2-node HA, and Kafka. I'd love to dive deeper into any part you're curious about—schema, procedures, failover, or benchmarks!"

---

## Bonus: Top 4 Likely Interviewer Follow-Ups (20-Second Answers)

1. **"Wait — if each partition is single-threaded, doesn't that make VoltDB slow?"**
   > *"The exact opposite—single-threaded *per partition* means zero locks, zero latches, and zero context-switching overhead inside a core. You scale out by adding more partitions across cores and nodes, and each core pushes far more TPS than a lock-heavy multi-threaded engine fighting over the same rows."*

2. **"If everything runs in memory, what happens if a server loses power?"**
   > *"Two layers protect you: first, synchronous **`kfactor=1` (or higher)** replication means surviving nodes already hold identical committed state for zero data loss (`RPO = 0`). Second, in production Enterprise VoltDB, **command logging** and **periodic snapshots** persist transactions durably to disk for full-cluster restart recovery."*

3. **"Why Java stored procedures instead of just sending SQL from my microservice?"**
   > *"Sending 6 separate SQL calls from a microservice costs 6 network round-trips and leaves locks open across the network. Compiling logic into deterministic Java stored procedures moves compute *to the data*—1 network hop, zero open locks across RTTs, and guaranteed byte-identical replay on replicas."*

4. **"In production, what if a real corporate account actually *is* huge and causes hot-key skew like Step 5?"**
   > *"You model the partition key at the finest independent unit—e.g., individual `subscriber_id` / `device_id` instead of parent `enterprise_id`—for the high-frequency charging path, and only run occasional multi-partition rollups or pooled settlements at the corporate level."*
