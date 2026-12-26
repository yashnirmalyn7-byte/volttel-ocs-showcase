package com.volttel.service;

import com.volttel.model.Models.*;
import com.volttel.util.SeedData;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory fallback engine mirroring VoltTel's exact VoltDB schema, TTL eviction,
 * deterministic policy evaluation, materialized views, and 4-partition distribution.
 * Used automatically when VoltDB Docker is not running (clearly badged DEMO_MODE).
 */
public class SimulatedOcsEngine implements OcsEngine {

    private static final int SIM_PARTITIONS = 4;
    private final EventStreamBridge streamBridge;

    private final Map<String, TariffPlan> plans = new ConcurrentHashMap<>();
    private final Map<String, CellTower> towers = new ConcurrentHashMap<>();
    private final Map<String, PolicyRule> rules = new ConcurrentHashMap<>();
    private final Map<Long, SubState> subscribers = new ConcurrentHashMap<>();
    private final Map<String, SessionState> sessions = new ConcurrentHashMap<>();
    private final Deque<Map<String, Object>> cdrs = new ArrayDeque<>();
    private final Deque<Map<String, Object>> alerts = new ArrayDeque<>();
    private final Map<Long, Deque<WinEvent>> windowEvents = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong(1);
    private final Object lock = new Object();

    private static final class SubState {
        final long id;
        final String msisdn;
        final String imsi;
        final String fullName;
        final String planId;
        long walletMicros;
        long dataQuotaKb;
        long voiceQuotaSec;
        long usedDataKb;
        long usedVoiceSec;
        int roamingEnabled = 1;
        int throttleKbps;
        String status = "ACTIVE";
        String lastTowerId;
        String lastCountry;
        long lastEventMs;

        SubState(SeedData.SeedSub s) {
            this.id = s.id();
            this.msisdn = "+1415555" + s.id();
            this.imsi = "31041000000" + s.id();
            this.fullName = s.name();
            this.planId = s.plan();
            this.walletMicros = s.walletMicros();
            this.dataQuotaKb = s.dataKb();
            this.voiceQuotaSec = s.voiceSec();
            this.lastTowerId = s.tower();
            this.lastCountry = s.country();
            this.lastEventMs = System.currentTimeMillis();
        }
    }

    private static final class SessionState {
        final String sessionId;
        final long subId;
        final String serviceType;
        final String towerId;
        final String countryCode;
        final long reservedUnits;
        final long reservedMicros;
        long consumedUnits;
        long consumedMicros;
        String state = "ACTIVE";
        String qosClass;
        final long updatedMs;

        SessionState(String sessionId, long subId, String serviceType, String towerId, String countryCode,
                     long reservedUnits, long reservedMicros, String qosClass, long updatedMs) {
            this.sessionId = sessionId;
            this.subId = subId;
            this.serviceType = serviceType;
            this.towerId = towerId;
            this.countryCode = countryCode;
            this.reservedUnits = reservedUnits;
            this.reservedMicros = reservedMicros;
            this.qosClass = qosClass;
            this.updatedMs = updatedMs;
        }
    }

    private record WinEvent(String eventId, String towerId, String countryCode, String serviceType, long units, boolean roaming, long tsMs) {}

    public SimulatedOcsEngine(EventStreamBridge streamBridge) {
        this.streamBridge = streamBridge;
        for (TariffPlan p : SeedData.TARIFF_PLANS) plans.put(p.planId(), p);
        for (CellTower t : SeedData.CELL_TOWERS) towers.put(t.towerId(), t);
        for (PolicyRule r : SeedData.POLICY_RULES) rules.put(r.ruleId(), r);
        for (SeedData.SeedSub s : SeedData.SUBSCRIBERS) {
            subscribers.put(s.id(), new SubState(s));
            windowEvents.put(s.id(), new ArrayDeque<>());
        }
    }

    @Override
    public String mode() { return "DEMO_MODE"; }

    @Override
    public int partitionCount() { return SIM_PARTITIONS; }

    private void pruneTtl(long nowMs) {
        long winCutoff = nowMs - 60_000L;
        for (Deque<WinEvent> q : windowEvents.values()) {
            while (!q.isEmpty() && q.peekFirst().tsMs() < winCutoff) q.pollFirst();
        }
    }

    @Override
    public ReserveResult reserveQuota(ReserveRequest req) {
        long startNs = System.nanoTime();
        String eventId = req.eventId() != null ? req.eventId() : "EVT-" + seq.getAndIncrement();
        String sessionId = req.sessionId() != null ? req.sessionId() : "SES-" + req.subscriberId() + "-" + seq.get();
        String serviceType = "VOICE".equalsIgnoreCase(req.serviceType()) ? "VOICE" : "DATA";
        long nowMs = System.currentTimeMillis();

        StreamEvent toEmit = null;
        ReserveResult res;

        synchronized (lock) {
            pruneTtl(nowMs);
            SubState sub = subscribers.get(req.subscriberId());
            if (sub == null) throw new IllegalArgumentException("Subscriber not found: " + req.subscriberId());
            CellTower tower = towers.get(req.towerId());
            if (tower == null) throw new IllegalArgumentException("Tower not found: " + req.towerId());
            TariffPlan plan = plans.get(sub.planId);

            long burstThrottle = Long.MAX_VALUE;
            long burstBlock = Long.MAX_VALUE;
            boolean checkTravel = false;
            boolean roamSurcharge = false;
            boolean roamBlockAll = false;
            long lowBalThreshold = -1L;

            for (PolicyRule r : rules.values()) {
                if (!r.enabled()) continue;
                if (!"ALL".equals(r.serviceType()) && !r.serviceType().equals(serviceType)) continue;
                switch (r.conditionType()) {
                    case "BURST_EVENTS" -> {
                        if ("THROTTLE".equals(r.action())) burstThrottle = Math.min(burstThrottle, r.thresholdValue());
                        if ("BLOCK".equals(r.action())) burstBlock = Math.min(burstBlock, r.thresholdValue());
                    }
                    case "IMPOSSIBLE_TRAVEL" -> checkTravel = true;
                    case "ROAMING_CHECK" -> roamSurcharge = true;
                    case "ROAMING_BLOCK" -> roamBlockAll = true;
                    case "LOW_BALANCE" -> lowBalThreshold = r.thresholdValue();
                    default -> {}
                }
            }

            Deque<WinEvent> wq = windowEvents.computeIfAbsent(sub.id, k -> new ArrayDeque<>());
            long windowCount = wq.size();
            long windowUnits = 0L;
            String prevCountry = null;
            String prevTower = null;
            for (WinEvent we : wq) {
                windowUnits += we.units();
                prevCountry = we.countryCode();
                prevTower = we.towerId();
            }

            long baseCharge = "DATA".equals(serviceType)
                ? (req.requestedUnits() * plan.dataRateMicrosMb()) / 1024L
                : req.requestedUnits() * plan.voiceRateMicrosSec();
            if (baseCharge < 1000L && req.requestedUnits() > 0L) baseCharge = 1000L;
            long effectiveCharge = (tower.isRoaming() && roamSurcharge)
                ? (baseCharge * plan.roamMultiplierBps()) / 10000L : baseCharge;

            String decision = "GRANTED";
            String reason = "OK";
            String qos = "DATA".equals(serviceType) ? "5QI-9" : "5QI-1";
            long granted = req.requestedUnits();
            long charge = effectiveCharge;
            int newThrottle = 0;
            String newStatus = "ACTIVE";
            String alertType = null, severity = null, action = null, details = null;
            long nextWinCount = windowCount + 1;

            if (tower.isRoaming() && (roamBlockAll || sub.roamingEnabled == 0)) {
                decision = "BLOCKED_POLICY"; reason = "ROAMING_BLOCK"; granted = 0; charge = 0; qos = "BLOCKED";
                alertType = "ROAMING_BLOCK"; severity = "HIGH"; action = "BLOCK";
                details = "Roaming denied at tower " + tower.towerId() + " (" + tower.countryCode() + ") by PCRF rule ROAMING_BLOCK";
            } else if (checkTravel && prevCountry != null && !prevCountry.equals(tower.countryCode())) {
                decision = "BLOCKED_POLICY"; reason = "IMPOSSIBLE_TRAVEL:" + prevCountry + "->" + tower.countryCode();
                granted = 0; charge = 0; qos = "BLOCKED";
                alertType = "IMPOSSIBLE_TRAVEL"; severity = "CRITICAL"; action = "BLOCK";
                details = "SIM switched " + prevTower + " (" + prevCountry + ") -> " + tower.towerId() + " (" + tower.countryCode() + ") inside 60s TTL window";
            } else if (nextWinCount > burstBlock) {
                decision = "BLOCKED_POLICY"; reason = "BURST_BLOCK:cnt=" + nextWinCount;
                granted = 0; charge = 0; qos = "BLOCKED"; newStatus = "THROTTLED"; newThrottle = plan.throttleKbps();
                alertType = "BURST_STORM"; severity = "CRITICAL"; action = "BLOCK";
                details = "Subscriber exceeded severe 60s burst limit (" + nextWinCount + " > " + burstBlock + " events)";
            } else if ("DATA".equals(serviceType) && sub.dataQuotaKb < req.requestedUnits()) {
                if (sub.dataQuotaKb > 0) {
                    granted = sub.dataQuotaKb; charge = (granted * plan.dataRateMicrosMb()) / 1024L;
                    decision = "GRANTED_THROTTLED"; reason = "PARTIAL_QUOTA";
                    newThrottle = plan.throttleKbps(); newStatus = "THROTTLED"; qos = "THROTTLED";
                } else {
                    decision = "REJECTED_QUOTA"; reason = "DATA_QUOTA_EXHAUSTED"; granted = 0; charge = 0; qos = "BLOCKED";
                }
                alertType = "QUOTA_EXHAUSTED"; severity = "HIGH"; action = granted > 0 ? "THROTTLE" : "BLOCK";
                details = "Data quota exhausted; remaining=" + sub.dataQuotaKb + " KB";
            } else if ("VOICE".equals(serviceType) && sub.voiceQuotaSec < req.requestedUnits()) {
                decision = "REJECTED_QUOTA"; reason = "VOICE_QUOTA_EXHAUSTED"; granted = 0; charge = 0; qos = "BLOCKED";
                alertType = "QUOTA_EXHAUSTED"; severity = "HIGH"; action = "BLOCK";
                details = "Voice quota exhausted; remaining=" + sub.voiceQuotaSec + " sec";
            } else if (sub.walletMicros < charge) {
                decision = "REJECTED_QUOTA"; reason = "INSUFFICIENT_WALLET"; granted = 0; charge = 0; qos = "BLOCKED";
                alertType = "LOW_BALANCE"; severity = "HIGH"; action = "BLOCK";
                details = "Wallet balance " + sub.walletMicros + " micros below required " + effectiveCharge;
            } else if (nextWinCount > burstThrottle) {
                decision = "GRANTED_THROTTLED"; reason = "BURST_THROTTLE:cnt=" + nextWinCount;
                newThrottle = plan.throttleKbps(); newStatus = "THROTTLED"; qos = "THROTTLED";
                alertType = "BURST_STORM"; severity = "MEDIUM"; action = "THROTTLE";
                details = "60s TTL window hit " + nextWinCount + " events (> " + burstThrottle + "); QoS throttled to " + plan.throttleKbps() + " kbps";
            } else if (lowBalThreshold > 0 && (sub.walletMicros - charge) < lowBalThreshold && "DATA".equals(serviceType)) {
                decision = "GRANTED_THROTTLED"; reason = "LOW_BALANCE_GUARD";
                newThrottle = plan.throttleKbps(); newStatus = "THROTTLED"; qos = "THROTTLED";
                alertType = "LOW_BALANCE"; severity = "LOW"; action = "THROTTLE";
                details = "Balance after reservation fell below guard threshold; QoS throttled";
            } else if (tower.isRoaming() && roamSurcharge) {
                decision = "ROAMING_SURCHARGE"; reason = "ROAM_" + (plan.roamMultiplierBps() / 100.0) + "%";
                alertType = "ROAMING_SURCHARGE"; severity = "LOW"; action = "SURCHARGE";
                details = "Foreign tower " + tower.towerId() + " (" + tower.countryCode() + ") applied " + plan.roamMultiplierBps() + " bps multiplier";
            }

            sub.walletMicros -= charge;
            if (granted > 0) {
                if ("DATA".equals(serviceType)) {
                    sub.dataQuotaKb -= granted;
                    sub.usedDataKb += granted;
                } else {
                    sub.voiceQuotaSec -= granted;
                    sub.usedVoiceSec += granted;
                }
                sessions.put(sessionId, new SessionState(sessionId, sub.id, serviceType, tower.towerId(),
                    tower.countryCode(), granted, charge, qos, nowMs));
            }
            sub.throttleKbps = newThrottle;
            sub.status = newStatus;
            sub.lastTowerId = tower.towerId();
            sub.lastCountry = tower.countryCode();
            sub.lastEventMs = nowMs;

            wq.addLast(new WinEvent(eventId, tower.towerId(), tower.countryCode(), serviceType, req.requestedUnits(), tower.isRoaming(), nowMs));

            Map<String, Object> cdr = new LinkedHashMap<>();
            cdr.put("event_id", eventId);
            cdr.put("subscriber_id", sub.id);
            cdr.put("session_id", sessionId);
            cdr.put("event_type", "CCR-I");
            cdr.put("service_type", serviceType);
            cdr.put("tower_id", tower.towerId());
            cdr.put("country_code", tower.countryCode());
            cdr.put("requested_units", req.requestedUnits());
            cdr.put("granted_units", granted);
            cdr.put("charge_micros", charge);
            cdr.put("balance_after_micros", sub.walletMicros);
            cdr.put("decision", decision);
            cdr.put("policy_reason", reason);
            cdr.put("event_ts", Instant.ofEpochMilli(nowMs).toString());
            cdrs.addFirst(cdr);
            while (cdrs.size() > 250) cdrs.removeLast();

            boolean exported = false;
            if (alertType != null) {
                exported = true;
                String alertId = "ALT-" + eventId;
                String tsIso = Instant.ofEpochMilli(nowMs).toString();
                Map<String, Object> alt = new LinkedHashMap<>();
                alt.put("alert_id", alertId);
                alt.put("subscriber_id", sub.id);
                alt.put("session_id", sessionId);
                alt.put("alert_type", alertType);
                alt.put("severity", severity);
                alt.put("action", action);
                alt.put("tower_id", tower.towerId());
                alt.put("country_code", tower.countryCode());
                alt.put("details", details);
                alt.put("created_ts", tsIso);
                alerts.addFirst(alt);
                while (alerts.size() > 150) alerts.removeLast();
                toEmit = new StreamEvent(alertId, sub.id, sessionId, alertType, severity, action,
                    tower.towerId(), tower.countryCode(), details, tsIso, "DEMO_STREAM", "");
            }

            long latUs = Math.max(80L, (System.nanoTime() - startNs) / 1000L);
            res = new ReserveResult(eventId, sessionId, sub.id, decision, reason, qos, granted, charge,
                sub.walletMicros, nextWinCount, windowUnits + req.requestedUnits(), exported,
                tower.countryCode(), newStatus, latUs, partitionHint(sub.id), mode());
        }

        if (toEmit != null && streamBridge != null) {
            streamBridge.publish(toEmit);
        }
        return res;
    }

    @Override
    public CommitResult commitUsage(long subscriberId, String eventId, String sessionId, long actualUnits) {
        long startNs = System.nanoTime();
        synchronized (lock) {
            SessionState s = sessions.get(sessionId);
            if (s == null || s.subId != subscriberId) throw new IllegalArgumentException("Session not found");
            if (!"ACTIVE".equals(s.state)) throw new IllegalStateException("Session already closed");
            SubState sub = subscribers.get(subscriberId);
            long clamped = Math.max(0L, Math.min(actualUnits, s.reservedUnits));
            long actualMicros = s.reservedUnits > 0 ? (s.reservedMicros * clamped) / s.reservedUnits : 0L;
            long refundUnits = s.reservedUnits - clamped;
            long refundMicros = s.reservedMicros - actualMicros;
            sub.walletMicros += refundMicros;
            if ("DATA".equals(s.serviceType)) {
                sub.dataQuotaKb += refundUnits;
                sub.usedDataKb = Math.max(0, sub.usedDataKb - refundUnits);
            } else {
                sub.voiceQuotaSec += refundUnits;
                sub.usedVoiceSec = Math.max(0, sub.usedVoiceSec - refundUnits);
            }
            s.consumedUnits = clamped;
            s.consumedMicros = actualMicros;
            s.state = "CLOSED";
            long latUs = Math.max(90L, (System.nanoTime() - startNs) / 1000L);
            return new CommitResult(sessionId, clamped, refundUnits, refundMicros, sub.walletMicros, latUs);
        }
    }

    @Override
    public TransferResult transferFamilyQuota(String eventId, long fromId, long toId, long amountMicros, long quotaKb) {
        long startNs = System.nanoTime();
        // Simulated slight cross-partition coordinator overhead so histograms illustrate the concept accurately
        try { Thread.sleep(0, 450_000); } catch (InterruptedException ignored) {}
        synchronized (lock) {
            SubState from = subscribers.get(fromId);
            SubState to = subscribers.get(toId);
            if (from == null || to == null) throw new IllegalArgumentException("Subscriber not found");
            String status;
            if (from.walletMicros < amountMicros || from.dataQuotaKb < quotaKb) {
                status = "REJECTED_QUOTA";
            } else {
                from.walletMicros -= amountMicros;
                from.dataQuotaKb -= quotaKb;
                to.walletMicros += amountMicros;
                to.dataQuotaKb += quotaKb;
                status = "MULTI_PARTITION_ACID";
                long nowMs = System.currentTimeMillis();
                Map<String, Object> cdr = new LinkedHashMap<>();
                cdr.put("event_id", eventId + "-D");
                cdr.put("subscriber_id", fromId);
                cdr.put("session_id", eventId);
                cdr.put("event_type", "TRANSFER");
                cdr.put("service_type", "WALLET");
                cdr.put("tower_id", from.lastTowerId);
                cdr.put("country_code", from.lastCountry);
                cdr.put("requested_units", quotaKb);
                cdr.put("granted_units", quotaKb);
                cdr.put("charge_micros", amountMicros);
                cdr.put("balance_after_micros", from.walletMicros);
                cdr.put("decision", "GRANTED");
                cdr.put("policy_reason", "MULTI_PART_DEBIT->SUB-" + toId);
                cdr.put("event_ts", Instant.ofEpochMilli(nowMs).toString());
                cdrs.addFirst(cdr);
                while (cdrs.size() > 250) cdrs.removeLast();
            }
            long latUs = Math.max(450L, (System.nanoTime() - startNs) / 1000L);
            return new TransferResult(eventId, status, fromId, toId, from.walletMicros, to.walletMicros, latUs, mode());
        }
    }

    @Override
    public PolicyRule togglePolicyRule(String ruleId, boolean enabled, long thresholdValue) {
        synchronized (lock) {
            PolicyRule old = rules.get(ruleId);
            if (old == null) throw new IllegalArgumentException("Rule not found: " + ruleId);
            PolicyRule updated = new PolicyRule(old.ruleId(), old.ruleName(), old.serviceType(),
                old.conditionType(), thresholdValue, old.action(), enabled, old.description());
            rules.put(ruleId, updated);
            return updated;
        }
    }

    @Override
    public Map<String, Object> topUpSubscriber(long subscriberId, long addMicros, long addDataKb, long addVoiceSec) {
        synchronized (lock) {
            SubState s = subscribers.get(subscriberId);
            if (s == null) throw new IllegalArgumentException("Subscriber not found");
            s.walletMicros += addMicros;
            s.dataQuotaKb += addDataKb;
            s.voiceQuotaSec += addVoiceSec;
            s.throttleKbps = 0;
            s.status = "ACTIVE";
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("subscriber_id", s.id);
            m.put("wallet_micros", s.walletMicros);
            m.put("data_quota_kb", s.dataQuotaKb);
            m.put("voice_quota_sec", s.voiceQuotaSec);
            m.put("status", s.status);
            return m;
        }
    }

    @Override
    public Map<String, Object> getSubscriberInspector(long subscriberId) {
        long nowMs = System.currentTimeMillis();
        synchronized (lock) {
            pruneTtl(nowMs);
            SubState s = subscribers.get(subscriberId);
            if (s == null) return Map.of("error", "Subscriber not found");
            Map<String, Object> profile = new LinkedHashMap<>();
            profile.put("subscriber_id", s.id);
            profile.put("msisdn", s.msisdn);
            profile.put("imsi", s.imsi);
            profile.put("full_name", s.fullName);
            profile.put("plan_id", s.planId);
            profile.put("wallet_micros", s.walletMicros);
            profile.put("data_quota_kb", s.dataQuotaKb);
            profile.put("voice_quota_sec", s.voiceQuotaSec);
            profile.put("used_data_kb", s.usedDataKb);
            profile.put("used_voice_sec", s.usedVoiceSec);
            profile.put("throttle_kbps", s.throttleKbps);
            profile.put("status", s.status);
            profile.put("last_tower_id", s.lastTowerId);
            profile.put("last_country", s.lastCountry);

            List<Map<String, Object>> subSessions = new ArrayList<>();
            for (SessionState ss : sessions.values()) {
                if (ss.subId == subscriberId) {
                    subSessions.add(Map.of(
                        "session_id", ss.sessionId, "service_type", ss.serviceType, "tower_id", ss.towerId,
                        "country_code", ss.countryCode, "reserved_units", ss.reservedUnits, "state", ss.state,
                        "qos_class", ss.qosClass
                    ));
                }
                if (subSessions.size() >= 12) break;
            }
            List<Map<String, Object>> subCdrs = cdrs.stream()
                .filter(r -> Objects.equals(r.get("subscriber_id"), subscriberId)).limit(20).toList();
            List<Map<String, Object>> subAlerts = alerts.stream()
                .filter(r -> Objects.equals(r.get("subscriber_id"), subscriberId)).limit(10).toList();

            List<Map<String, Object>> winList = new ArrayList<>();
            Deque<WinEvent> wq = windowEvents.getOrDefault(subscriberId, new ArrayDeque<>());
            for (WinEvent we : wq) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("event_id", we.eventId());
                m.put("tower_id", we.towerId());
                m.put("country_code", we.countryCode());
                m.put("service_type", we.serviceType());
                m.put("units", we.units());
                m.put("event_ts", Instant.ofEpochMilli(we.tsMs()).toString());
                m.put("ttl_remaining_sec", Math.max(0L, 60L - (nowMs - we.tsMs()) / 1000L));
                winList.add(m);
            }
            Collections.reverse(winList);

            Map<String, Object> out = new LinkedHashMap<>();
            out.put("profile", profile);
            out.put("sessions", subSessions);
            out.put("cdrs", subCdrs);
            out.put("alerts", subAlerts);
            out.put("windowEvents", winList);
            out.put("partitionHint", partitionHint(subscriberId));
            return out;
        }
    }

    @Override
    public Map<String, Object> getNetworkSnapshot() {
        long nowMs = System.currentTimeMillis();
        synchronized (lock) {
            pruneTtl(nowMs);
            Map<String, long[]> decAgg = new TreeMap<>();
            Map<String, long[]> towerAgg = new TreeMap<>();
            for (Map<String, Object> c : cdrs) {
                String dk = c.get("decision") + "|" + c.get("service_type");
                decAgg.computeIfAbsent(dk, k -> new long[3]);
                long[] d = decAgg.get(dk);
                d[0]++;
                d[1] += ((Number) c.get("charge_micros")).longValue();
                d[2] += ((Number) c.get("granted_units")).longValue();

                String tk = c.get("tower_id") + "|" + c.get("country_code");
                towerAgg.computeIfAbsent(tk, k -> new long[3]);
                long[] t = towerAgg.get(tk);
                t[0]++;
                t[1] += ((Number) c.get("granted_units")).longValue();
                t[2] += ((Number) c.get("charge_micros")).longValue();
            }

            List<Map<String, Object>> decList = new ArrayList<>();
            decAgg.forEach((k, v) -> {
                String[] parts = k.split("\\|");
                decList.add(Map.of("decision", parts[0], "service_type", parts[1],
                    "event_count", v[0], "total_charge_micros", v[1], "total_granted_units", v[2]));
            });

            List<Map<String, Object>> towerList = new ArrayList<>();
            towerAgg.forEach((k, v) -> {
                String[] parts = k.split("\\|");
                towerList.add(Map.of("tower_id", parts[0], "country_code", parts[1],
                    "event_count", v[0], "total_units", v[1], "total_charge_micros", v[2]));
            });

            Map<String, long[]> alertAgg = new TreeMap<>();
            for (Map<String, Object> a : alerts) {
                String ak = a.get("alert_type") + "|" + a.get("severity") + "|" + a.get("action");
                alertAgg.computeIfAbsent(ak, k -> new long[1])[0]++;
            }
            List<Map<String, Object>> alertList = new ArrayList<>();
            alertAgg.forEach((k, v) -> {
                String[] p = k.split("\\|");
                alertList.add(Map.of("alert_type", p[0], "severity", p[1], "action", p[2], "alert_count", v[0]));
            });

            long winTotal = windowEvents.values().stream().mapToLong(Deque::size).sum();

            Map<String, Object> out = new LinkedHashMap<>();
            out.put("decisionStats", decList);
            out.put("towerLoad", towerList);
            out.put("alertSummary", alertList);
            out.put("rules", new ArrayList<>(rules.values()));
            out.put("windowRows", winTotal);
            out.put("towers", SeedData.CELL_TOWERS);
            return out;
        }
    }

    @Override
    public Map<String, Object> getRecentEvents() {
        synchronized (lock) {
            List<Map<String, Object>> subs = subscribers.values().stream()
                .sorted(Comparator.comparingLong(s -> s.id))
                .map(s -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("subscriber_id", s.id);
                    m.put("msisdn", s.msisdn);
                    m.put("full_name", s.fullName);
                    m.put("plan_id", s.planId);
                    m.put("wallet_micros", s.walletMicros);
                    m.put("data_quota_kb", s.dataQuotaKb);
                    m.put("voice_quota_sec", s.voiceQuotaSec);
                    m.put("status", s.status);
                    m.put("throttle_kbps", s.throttleKbps);
                    m.put("last_tower_id", s.lastTowerId);
                    m.put("last_country", s.lastCountry);
                    return m;
                }).toList();
            return Map.of(
                "cdrs", cdrs.stream().limit(40).toList(),
                "alerts", alerts.stream().limit(25).toList(),
                "subscribers", subs
            );
        }
    }

    @Override
    public SqlResult runAdHocSql(String sql) {
        return new SqlResult(
            List.of("info"),
            List.of(List.of("DEMO_MODE active — start VoltDB Docker (`docker compose up -d && ./voltdb/init-db.sh`) to execute live @AdHoc SQL.")),
            120L, 1, null
        );
    }

    @Override
    public ClusterStatus getClusterStatus() {
        List<Map<String, Object>> pStats = new ArrayList<>();
        synchronized (lock) {
            int[] subCounts = new int[SIM_PARTITIONS];
            for (SubState s : subscribers.values()) subCounts[partitionHint(s.id)]++;
            for (int i = 0; i < SIM_PARTITIONS; i++) {
                pStats.add(Map.of("partition", i, "table", "SUBSCRIBERS", "tuple_count", subCounts[i], "memory_kb", subCounts[i] * 2));
            }
        }
        return new ClusterStatus(
            "DEMO_MODE", "Simulated", "In-Memory Preview (Start Docker for VoltDB 15.2.0)",
            List.of("in-memory"), 1, SIM_PARTITIONS, 0, false, pStats,
            List.of(Map.of("host", "in-memory", "status", "SIMULATED", "role", "PREVIEW"))
        );
    }
}
