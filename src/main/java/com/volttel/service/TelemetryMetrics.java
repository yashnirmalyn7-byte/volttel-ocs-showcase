package com.volttel.service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Lock-free rolling telemetry collector for real-time SVG charts.
 * Tracks 60 one-second buckets separated by Single-Partition vs Multi-Partition latency.
 */
public class TelemetryMetrics {

    private static final int BUCKET_COUNT = 60;
    private static final int LATENCY_SAMPLES = 2000;

    private static final class SecondBucket {
        volatile long epochSec = -1;
        final LongAdder total = new LongAdder();
        final LongAdder granted = new LongAdder();
        final LongAdder throttled = new LongAdder();
        final LongAdder surcharge = new LongAdder();
        final LongAdder rejected = new LongAdder();
        final LongAdder blocked = new LongAdder();
        final LongAdder multiPart = new LongAdder();
        final LongAdder errors = new LongAdder();
        final LongAdder spLatencySumUs = new LongAdder();
        final LongAdder spCount = new LongAdder();
        final LongAdder mpLatencySumUs = new LongAdder();
        final LongAdder mpCount = new LongAdder();

        void resetIfNeeded(long sec) {
            if (epochSec != sec) {
                synchronized (this) {
                    if (epochSec != sec) {
                        epochSec = sec;
                        total.reset();
                        granted.reset();
                        throttled.reset();
                        surcharge.reset();
                        rejected.reset();
                        blocked.reset();
                        multiPart.reset();
                        errors.reset();
                        spLatencySumUs.reset();
                        spCount.reset();
                        mpLatencySumUs.reset();
                        mpCount.reset();
                    }
                }
            }
        }
    }

    private final SecondBucket[] buckets = new SecondBucket[BUCKET_COUNT];
    private final long[] spRing = new long[LATENCY_SAMPLES];
    private final long[] mpRing = new long[LATENCY_SAMPLES];
    private final AtomicLong spIdx = new AtomicLong();
    private final AtomicLong mpIdx = new AtomicLong();

    private final LongAdder totalSinglePart = new LongAdder();
    private final LongAdder totalMultiPart = new LongAdder();
    private final LongAdder totalErrors = new LongAdder();
    private final ConcurrentHashMap<String, LongAdder> decisionTotals = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, LongAdder> partitionHits = new ConcurrentHashMap<>();

    public TelemetryMetrics() {
        for (int i = 0; i < BUCKET_COUNT; i++) {
            buckets[i] = new SecondBucket();
        }
    }

    private SecondBucket currentBucket() {
        long sec = System.currentTimeMillis() / 1000L;
        SecondBucket b = buckets[(int) Math.floorMod(sec, BUCKET_COUNT)];
        b.resetIfNeeded(sec);
        return b;
    }

    public void recordSinglePartition(String decision, long latencyUs, int partitionHint) {
        SecondBucket b = currentBucket();
        b.total.increment();
        b.spCount.increment();
        b.spLatencySumUs.add(latencyUs);
        recordDecision(b, decision);
        totalSinglePart.increment();
        decisionTotals.computeIfAbsent(decision, k -> new LongAdder()).increment();
        partitionHits.computeIfAbsent(partitionHint, k -> new LongAdder()).increment();
        spRing[(int) Math.floorMod(spIdx.getAndIncrement(), LATENCY_SAMPLES)] = latencyUs;
    }

    public void recordMultiPartition(String decision, long latencyUs) {
        SecondBucket b = currentBucket();
        b.total.increment();
        b.multiPart.increment();
        b.mpCount.increment();
        b.mpLatencySumUs.add(latencyUs);
        recordDecision(b, decision);
        totalMultiPart.increment();
        decisionTotals.computeIfAbsent(decision, k -> new LongAdder()).increment();
        mpRing[(int) Math.floorMod(mpIdx.getAndIncrement(), LATENCY_SAMPLES)] = latencyUs;
    }

    public void recordError() {
        currentBucket().errors.increment();
        totalErrors.increment();
    }

    private void recordDecision(SecondBucket b, String decision) {
        if (decision == null) return;
        switch (decision) {
            case "GRANTED", "MULTI_PARTITION_ACID" -> b.granted.increment();
            case "GRANTED_THROTTLED" -> b.throttled.increment();
            case "ROAMING_SURCHARGE" -> b.surcharge.increment();
            case "REJECTED_QUOTA" -> b.rejected.increment();
            case "BLOCKED_POLICY" -> b.blocked.increment();
            default -> b.granted.increment();
        }
    }

    public Map<String, Object> snapshot(int partitionCount) {
        long nowSec = System.currentTimeMillis() / 1000L;
        List<Map<String, Object>> series = new ArrayList<>(BUCKET_COUNT);
        long currentTps = 0;
        for (int i = BUCKET_COUNT - 1; i >= 0; i--) {
            long sec = nowSec - i;
            SecondBucket b = buckets[(int) Math.floorMod(sec, BUCKET_COUNT)];
            Map<String, Object> pt = new LinkedHashMap<>();
            pt.put("sec", sec);
            if (b.epochSec == sec) {
                long t = b.total.sum();
                pt.put("total", t);
                pt.put("granted", b.granted.sum());
                pt.put("throttled", b.throttled.sum());
                pt.put("surcharge", b.surcharge.sum());
                pt.put("rejected", b.rejected.sum());
                pt.put("blocked", b.blocked.sum());
                pt.put("multiPart", b.multiPart.sum());
                pt.put("errors", b.errors.sum());
                long spc = b.spCount.sum();
                long mpc = b.mpCount.sum();
                pt.put("spAvgUs", spc > 0 ? b.spLatencySumUs.sum() / spc : 0);
                pt.put("mpAvgUs", mpc > 0 ? b.mpLatencySumUs.sum() / mpc : 0);
                if (i == 1) currentTps = t;
            } else {
                pt.put("total", 0L);
                pt.put("granted", 0L);
                pt.put("throttled", 0L);
                pt.put("surcharge", 0L);
                pt.put("rejected", 0L);
                pt.put("blocked", 0L);
                pt.put("multiPart", 0L);
                pt.put("errors", 0L);
                pt.put("spAvgUs", 0L);
                pt.put("mpAvgUs", 0L);
            }
            series.add(pt);
        }

        Map<String, Long> spPct = percentiles(spRing, Math.min(spIdx.get(), LATENCY_SAMPLES));
        Map<String, Long> mpPct = percentiles(mpRing, Math.min(mpIdx.get(), LATENCY_SAMPLES));

        List<Long> partDist = new ArrayList<>();
        for (int p = 0; p < Math.max(1, partitionCount); p++) {
            LongAdder a = partitionHits.get(p);
            partDist.add(a != null ? a.sum() : 0L);
        }

        Map<String, Long> decMap = new LinkedHashMap<>();
        decisionTotals.forEach((k, v) -> decMap.put(k, v.sum()));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("liveTps", currentTps);
        out.put("totalSinglePart", totalSinglePart.sum());
        out.put("totalMultiPart", totalMultiPart.sum());
        out.put("totalErrors", totalErrors.sum());
        out.put("singlePartPercentiles", spPct);
        out.put("multiPartPercentiles", mpPct);
        out.put("decisionTotals", decMap);
        out.put("partitionHits", partDist);
        out.put("series", series);
        return out;
    }

    public static Map<String, Long> percentiles(long[] ring, long count) {
        int n = (int) Math.min(count, ring.length);
        Map<String, Long> out = new LinkedHashMap<>();
        if (n <= 0) {
            out.put("p50", 0L);
            out.put("p95", 0L);
            out.put("p99", 0L);
            out.put("avg", 0L);
            return out;
        }
        long[] copy = Arrays.copyOf(ring, n);
        Arrays.sort(copy);
        long sum = 0;
        for (long v : copy) sum += v;
        out.put("p50", copy[Math.min(n - 1, (int) (n * 0.50))]);
        out.put("p95", copy[Math.min(n - 1, (int) (n * 0.95))]);
        out.put("p99", copy[Math.min(n - 1, (int) (n * 0.99))]);
        out.put("avg", sum / n);
        return out;
    }
}
