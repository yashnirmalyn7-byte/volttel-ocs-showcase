package com.volttel.service;

import com.volttel.model.Models.*;
import com.volttel.util.SeedData;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Automated real-time 5G charging traffic simulator + one-click scenario engine + benchmark lab.
 *
 * Replaces manual button clicking with live, realistic, controllable traffic streams:
 *   - Start/Pause live traffic toggle with configurable TPS (1..500)
 *   - Six one-click automated interview scenarios with countdown progress
 *   - Custom async stress-test benchmark runner comparing Single- vs Multi-Partition latency
 */
public class TrafficSimulator {

    public record ScenarioMeta(
        String id,
        String name,
        String badge,
        int defaultDurationSec,
        int targetTps,
        String summary,
        String voltdbFeature,
        String differentiator
    ) {}

    public static final List<ScenarioMeta> SCENARIOS = List.of(
        new ScenarioMeta(
            "NORMAL_RUSH", "Normal 5G Rush", "BASELINE", 30, 35,
            "Balanced CCR-I data & voice reservations across 40 subscribers and 4 US home towers.",
            "Single-Partition ACID + Replicated Table Joins",
            "Zero locks, zero network hops per charging request; sub-ms deterministic execution."
        ),
        new ScenarioMeta(
            "VELOCITY_STORM", "Velocity / Burst Storm", "TTL 60s", 20, 30,
            "Spreads rapid traffic across 15 subscribers (1001–1015) so you can watch green → amber throttle → red block unfold smoothly.",
            "Native USING TTL 60 SECONDS Sliding Window",
            "No Redis sidecar or cron cleanup — expired rows auto-evict inside VoltDB RAM so traffic self-heals."
        ),
        new ScenarioMeta(
            "SIMBOX_WAVE", "Geo-Mismatch / SIM-Box Wave", "FRAUD", 20, 20,
            "Switches the same IMSIs rapidly between US, Tokyo, London, and Sao Paulo towers within seconds.",
            "Deterministic Window Check + Policy Export Stream",
            "Instant inline BLOCK before quota leaks, with async HMAC-webhook & Kafka fan-out off the critical path."
        ),
        new ScenarioMeta(
            "PARTITION_BURST", "Partition Hotspot Skew", "SHARDING", 18, 60,
            "Forces 95% of traffic onto one subscriber partition key (1001) to demonstrate single-core queuing vs balanced parallelism.",
            "Partitioned Single-Threaded Execution Sites",
            "Shows architects *why* partition key design matters in shared-nothing VoltDB clusters."
        ),
        new ScenarioMeta(
            "MULTI_PART_MIX", "Multi-Partition Transfer Mix", "ACID 2PC", 20, 30,
            "Injects 50% cross-partition family quota transfers alongside single-partition CCR-I calls.",
            "Strict Serializable Multi-Partition Coordination",
            "Watch p50/p95/p99 histograms cleanly split Single-Partition vs Multi-Partition latency live."
        ),
        new ScenarioMeta(
            "ROAMING_WAVE", "International Roaming Surge", "POLICY", 20, 25,
            "Drives heavy traffic through JP/UK/SG/BR towers — flip ROAMING_BLOCK mid-stream to watch instant cluster-wide cutover.",
            "Replicated Policy Rule Broadcast",
            "Toggle one row in policy_rules and every partition enforces it on the very next transaction."
        )
    );

    private final OcsEngine engine;
    private final TelemetryMetrics metrics;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "volttel-sim-scheduler"); t.setDaemon(true); return t;
    });
    private final ExecutorService workers = Executors.newFixedThreadPool(16, r -> {
        Thread t = new Thread(r, "volttel-sim-worker"); t.setDaemon(true); return t;
    });

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger targetTps = new AtomicInteger(20);
    private final AtomicInteger roamPct = new AtomicInteger(15);
    private final AtomicInteger transferPct = new AtomicInteger(8);
    private final AtomicInteger voicePct = new AtomicInteger(25);
    private final AtomicLong seq = new AtomicLong(1);
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private final AtomicLong totalSimEvents = new AtomicLong();

    private volatile String activeScenario = null;
    private volatile long scenarioStartMs = 0L;
    private volatile long scenarioEndMs = 0L;
    private volatile boolean autoStopAfterScenario = false;
    private volatile double fractionalCredits = 0.0;
    private volatile long lastTickNs = System.nanoTime();
    private volatile String lastActionMessage = "Idle — click Start Live Traffic or launch a scenario";

    private final Deque<BenchmarkResult> benchmarkHistory = new ArrayDeque<>();
    private final AtomicBoolean benchmarkRunning = new AtomicBoolean(false);

    public TrafficSimulator(OcsEngine engine, TelemetryMetrics metrics) {
        this.engine = engine;
        this.metrics = metrics;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::tick, 50, 50, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        long nowNs = System.nanoTime();
        double dtSec = Math.min(0.25, (nowNs - lastTickNs) / 1_000_000_000.0);
        lastTickNs = nowNs;

        long nowMs = System.currentTimeMillis();
        if (activeScenario != null && nowMs >= scenarioEndMs) {
            String finished = activeScenario;
            activeScenario = null;
            lastActionMessage = "Scenario completed: " + finished;
            if (autoStopAfterScenario) {
                running.set(false);
                autoStopAfterScenario = false;
            }
        }

        if (!running.get()) {
            fractionalCredits = 0.0;
            return;
        }

        // Prevent runaway backlog under Docker amd64 emulation
        if (inFlight.get() > 64) return;

        int rate = currentEffectiveTps();
        fractionalCredits += rate * dtSec;
        int toDispatch = (int) Math.min(fractionalCredits, 40);
        fractionalCredits -= toDispatch;

        for (int i = 0; i < toDispatch; i++) {
            inFlight.incrementAndGet();
            workers.submit(() -> {
                try {
                    dispatchOneEvent();
                } catch (Exception e) {
                    metrics.recordError();
                } finally {
                    inFlight.decrementAndGet();
                }
            });
        }
    }

    private int currentEffectiveTps() {
        String sc = activeScenario;
        if (sc == null) return Math.max(1, targetTps.get());
        return switch (sc) {
            case "NORMAL_RUSH" -> Math.max(targetTps.get(), 30);
            case "VELOCITY_STORM" -> Math.max(targetTps.get(), 30);
            case "SIMBOX_WAVE" -> Math.max(targetTps.get(), 20);
            case "PARTITION_BURST" -> Math.max(targetTps.get(), 60);
            case "MULTI_PART_MIX" -> Math.max(targetTps.get(), 30);
            case "ROAMING_WAVE" -> Math.max(targetTps.get(), 25);
            default -> targetTps.get();
        };
    }

    private void dispatchOneEvent() {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        long id = seq.incrementAndGet();
        String sc = activeScenario;

        // Auto top-up occasionally so long automated demos never permanently stall on depleted wallets
        if (id % 120 == 0) {
            long restoreSub = 1001L + rng.nextInt(40);
            try { engine.topUpSubscriber(restoreSub, 25_000_000L, 2_097_152L, 3600L); } catch (Exception ignored) {}
        }

        boolean doTransfer;
        if ("MULTI_PART_MIX".equals(sc)) {
            doTransfer = rng.nextInt(100) < 50;
        } else if (sc == null) {
            doTransfer = rng.nextInt(100) < transferPct.get();
        } else {
            doTransfer = false;
        }

        if (doTransfer) {
            long from = 1001L + rng.nextInt(40);
            long to = 1001L + rng.nextInt(40);
            if (to == from) to = (from == 1040L) ? 1001L : from + 1L;
            TransferResult tr = engine.transferFamilyQuota("SIM-TRF-" + id, from, to, 150_000L, 1024L);
            metrics.recordMultiPartition(tr.status(), tr.latencyUs());
            totalSimEvents.incrementAndGet();
            return;
        }

        long subId;
        String towerId;
        String svc = rng.nextInt(100) < voicePct.get() ? "VOICE" : "DATA";
        long units = "DATA".equals(svc) ? (512L + rng.nextInt(4096)) : (30L + rng.nextInt(180));

        if ("VELOCITY_STORM".equals(sc)) {
            subId = 1001L + rng.nextInt(15); // spread burst across 1001..1015 for a smoother green -> amber -> red ramp
            towerId = SeedData.HOME_TOWERS.get(0);
        } else if ("SIMBOX_WAVE".equals(sc)) {
            subId = 1004L + rng.nextInt(6);
            // Alternates home and roaming towers aggressively inside 60s window
            towerId = (id % 2 == 0)
                ? SeedData.HOME_TOWERS.get(rng.nextInt(SeedData.HOME_TOWERS.size()))
                : SeedData.ROAM_TOWERS.get(rng.nextInt(SeedData.ROAM_TOWERS.size()));
        } else if ("PARTITION_BURST".equals(sc)) {
            subId = rng.nextInt(100) < 95 ? 1001L : (1002L + rng.nextInt(39));
            towerId = SeedData.HOME_TOWERS.get(rng.nextInt(SeedData.HOME_TOWERS.size()));
        } else if ("ROAMING_WAVE".equals(sc)) {
            subId = 1010L + rng.nextInt(25);
            towerId = SeedData.ROAM_TOWERS.get(rng.nextInt(SeedData.ROAM_TOWERS.size()));
        } else {
            subId = 1001L + rng.nextInt(40);
            boolean roaming = sc == null && rng.nextInt(100) < roamPct.get();
            towerId = roaming
                ? SeedData.ROAM_TOWERS.get(rng.nextInt(SeedData.ROAM_TOWERS.size()))
                : SeedData.HOME_TOWERS.get(rng.nextInt(SeedData.HOME_TOWERS.size()));
        }

        ReserveRequest req = new ReserveRequest(subId, svc, towerId, units, "SIM-" + id, "SES-" + subId + "-" + id);
        ReserveResult res = engine.reserveQuota(req);
        metrics.recordSinglePartition(res.decision(), res.latencyUs(), res.partitionHint());
        totalSimEvents.incrementAndGet();
    }

    public void setRunning(boolean run) {
        this.running.set(run);
        if (!run) {
            this.activeScenario = null;
            this.autoStopAfterScenario = false;
            this.lastActionMessage = "Paused live traffic";
        } else {
            this.lastActionMessage = "Streaming live traffic at ~" + targetTps.get() + " TPS";
        }
    }

    public void configure(int tps, int roam, int transfer, int voice) {
        this.targetTps.set(Math.max(1, Math.min(500, tps)));
        this.roamPct.set(Math.max(0, Math.min(100, roam)));
        this.transferPct.set(Math.max(0, Math.min(80, transfer)));
        this.voicePct.set(Math.max(0, Math.min(100, voice)));
    }

    public Map<String, Object> launchScenario(String scenarioId, int durationOverride) {
        ScenarioMeta meta = SCENARIOS.stream()
            .filter(s -> s.id().equalsIgnoreCase(scenarioId))
            .findFirst()
            .orElseThrow(() -> new IllegalArgumentException("Unknown scenario: " + scenarioId));

        // Pre-seed healthy wallet for hotspot targets so the scenario tells a clean story
        if ("VELOCITY_STORM".equals(meta.id())) {
            for (long sid = 1001L; sid <= 1015L; sid++) {
                try { engine.topUpSubscriber(sid, 40_000_000L, 5_242_880L, 7200L); } catch (Exception ignored) {}
            }
        } else if ("PARTITION_BURST".equals(meta.id())) {
            for (long sid = 1001L; sid <= 1003L; sid++) {
                try { engine.topUpSubscriber(sid, 40_000_000L, 5_242_880L, 7200L); } catch (Exception ignored) {}
            }
        }
        int dur = durationOverride > 0 ? Math.min(120, durationOverride) : meta.defaultDurationSec();
        boolean wasRunning = running.get();
        this.activeScenario = meta.id();
        this.scenarioStartMs = System.currentTimeMillis();
        this.scenarioEndMs = scenarioStartMs + (dur * 1000L);
        this.autoStopAfterScenario = !wasRunning;
        this.running.set(true);
        this.lastActionMessage = "Running scenario: " + meta.name() + " (" + dur + "s)";
        return status();
    }

    public void stopScenario() {
        this.activeScenario = null;
        this.autoStopAfterScenario = false;
        this.lastActionMessage = running.get() ? "Returned to baseline traffic" : "Idle";
    }

    public BenchmarkResult runBenchmark(String label, int totalRequests, int concurrency, int multiPartPct, int hotKeyPct) {
        if (!benchmarkRunning.compareAndSet(false, true)) {
            throw new IllegalStateException("A benchmark is already running");
        }
        int count = Math.max(20, Math.min(2000, totalRequests));
        int conc = Math.max(1, Math.min(32, concurrency));
        int mpPct = Math.max(0, Math.min(100, multiPartPct));
        int hkPct = Math.max(0, Math.min(100, hotKeyPct));

        ExecutorService pool = Executors.newFixedThreadPool(conc);
        long[] allLat = new long[count];
        List<Long> spLat = Collections.synchronizedList(new ArrayList<>());
        List<Long> mpLat = Collections.synchronizedList(new ArrayList<>());
        Map<String, Long> decCounts = new ConcurrentHashMap<>();
        int[] partCounts = new int[Math.max(1, engine.partitionCount())];
        AtomicLong errors = new AtomicLong();
        AtomicInteger idx = new AtomicInteger();

        long startNs = System.nanoTime();
        CountDownLatch latch = new CountDownLatch(count);
        for (int i = 0; i < count; i++) {
            final int slot = i;
            pool.submit(() -> {
                try {
                    ThreadLocalRandom rng = ThreadLocalRandom.current();
                    long id = seq.incrementAndGet();
                    boolean isMp = rng.nextInt(100) < mpPct;
                    if (isMp) {
                        long from = 1001L + rng.nextInt(40);
                        long to = from == 1040L ? 1001L : from + 1L;
                        TransferResult tr = engine.transferFamilyQuota("BNK-TRF-" + id, from, to, 10000L, 128L);
                        allLat[slot] = tr.latencyUs();
                        mpLat.add(tr.latencyUs());
                        decCounts.merge(tr.status(), 1L, Long::sum);
                    } else {
                        long sub = rng.nextInt(100) < hkPct ? 1001L : (1001L + rng.nextInt(40));
                        String tower = SeedData.HOME_TOWERS.get(rng.nextInt(SeedData.HOME_TOWERS.size()));
                        ReserveResult rr = engine.reserveQuota(
                            new ReserveRequest(sub, "DATA", tower, 256L, "BNK-" + id, "BSES-" + sub + "-" + id));
                        allLat[slot] = rr.latencyUs();
                        spLat.add(rr.latencyUs());
                        decCounts.merge(rr.decision(), 1L, Long::sum);
                        synchronized (partCounts) {
                            partCounts[Math.floorMod(rr.partitionHint(), partCounts.length)]++;
                        }
                    }
                    idx.incrementAndGet();
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
        } finally {
            pool.shutdownNow();
            benchmarkRunning.set(false);
        }

        double durSec = Math.max(0.001, (System.nanoTime() - startNs) / 1_000_000_000.0);
        Map<String, Long> pct = TelemetryMetrics.percentiles(allLat, count);
        long spAvg = spLat.isEmpty() ? 0 : (long) spLat.stream().mapToLong(Long::longValue).average().orElse(0);
        long mpAvg = mpLat.isEmpty() ? 0 : (long) mpLat.stream().mapToLong(Long::longValue).average().orElse(0);
        List<Integer> dist = new ArrayList<>();
        for (int c : partCounts) dist.add(c);

        BenchmarkResult res = new BenchmarkResult(
            label != null && !label.isBlank() ? label : "Run " + (benchmarkHistory.size() + 1),
            count, conc, mpPct, hkPct,
            Math.round(durSec * 1000.0) / 1000.0,
            Math.round((count / durSec) * 10.0) / 10.0,
            pct.get("p50"), pct.get("p95"), pct.get("p99"), pct.get("avg"),
            spAvg, mpAvg, decCounts, dist, errors.get(), System.currentTimeMillis()
        );
        synchronized (benchmarkHistory) {
            benchmarkHistory.addFirst(res);
            while (benchmarkHistory.size() > 8) benchmarkHistory.removeLast();
        }
        return res;
    }

    public List<BenchmarkResult> getBenchmarkHistory() {
        synchronized (benchmarkHistory) {
            return new ArrayList<>(benchmarkHistory);
        }
    }

    public Map<String, Object> status() {
        long nowMs = System.currentTimeMillis();
        long remainingSec = 0;
        int progressPct = 0;
        if (activeScenario != null && scenarioEndMs > scenarioStartMs) {
            remainingSec = Math.max(0L, (scenarioEndMs - nowMs + 999L) / 1000L);
            progressPct = (int) Math.min(100, Math.max(0, ((nowMs - scenarioStartMs) * 100L) / (scenarioEndMs - scenarioStartMs)));
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("running", running.get());
        m.put("targetTps", targetTps.get());
        m.put("effectiveTps", running.get() ? currentEffectiveTps() : 0);
        m.put("roamPct", roamPct.get());
        m.put("transferPct", transferPct.get());
        m.put("voicePct", voicePct.get());
        m.put("activeScenario", activeScenario);
        m.put("scenarioRemainingSec", remainingSec);
        m.put("scenarioProgressPct", progressPct);
        m.put("totalSimEvents", totalSimEvents.get());
        m.put("inFlight", inFlight.get());
        m.put("message", lastActionMessage);
        m.put("benchmarkRunning", benchmarkRunning.get());
        m.put("scenarios", SCENARIOS);
        return m;
    }

    public void close() {
        running.set(false);
        scheduler.shutdownNow();
        workers.shutdownNow();
    }
}
