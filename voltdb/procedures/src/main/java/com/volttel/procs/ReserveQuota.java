package com.volttel.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.types.TimestampType;

/**
 * Single-partition ACID Diameter CCR-I / 5G N40 Online Charging & Policy Check.
 *
 * Executed entirely on the single partition owning subscriber_id:
 *   1. Reads subscriber state + local replicated joins (tariff_plans, cell_towers, policy_rules)
 *   2. Queries 60-second TTL sliding window (usage_window_events) for burst & impossible travel
 *   3. Atomically reserves wallet micros & data/voice quota
 *   4. Writes active_sessions, cdr_events, usage_window_events, policy_alerts
 *   5. Asynchronously emits policy events to policy_event_stream on throttle/surcharge/block
 *
 * Strictly deterministic: uses getTransactionTime() — never System.currentTimeMillis() or UUID.randomUUID().
 */
public class ReserveQuota extends VoltProcedure {

    public final SQLStmt getSubscriber = new SQLStmt(
        "SELECT subscriber_id, plan_id, wallet_micros, data_quota_kb, voice_quota_sec, " +
        "       used_data_kb, used_voice_sec, roaming_enabled, throttle_kbps, status, " +
        "       last_tower_id, last_country, last_event_ts " +
        "FROM subscribers WHERE subscriber_id = ?;"
    );

    public final SQLStmt getPlan = new SQLStmt(
        "SELECT plan_id, data_rate_micros_mb, voice_rate_micros_sec, roam_multiplier_bps, throttle_kbps, priority_tier " +
        "FROM tariff_plans WHERE plan_id = ?;"
    );

    public final SQLStmt getTower = new SQLStmt(
        "SELECT tower_id, region, country_code, is_roaming, max_mbps " +
        "FROM cell_towers WHERE tower_id = ?;"
    );

    public final SQLStmt getRules = new SQLStmt(
        "SELECT rule_id, service_type, condition_type, threshold_value, action, enabled " +
        "FROM policy_rules WHERE enabled = 1 ORDER BY rule_id;"
    );

    public final SQLStmt getWindowStats = new SQLStmt(
        "SELECT COUNT(*) AS event_cnt, COALESCE(SUM(units), 0) AS total_units " +
        "FROM usage_window_events " +
        "WHERE subscriber_id = ? AND event_ts >= ?;"
    );

    public final SQLStmt getRecentCountries = new SQLStmt(
        "SELECT country_code, tower_id, event_ts " +
        "FROM usage_window_events " +
        "WHERE subscriber_id = ? AND event_ts >= ? " +
        "ORDER BY event_ts DESC LIMIT 1;"
    );

    public final SQLStmt updateSubscriber = new SQLStmt(
        "UPDATE subscribers " +
        "SET wallet_micros = ?, data_quota_kb = ?, voice_quota_sec = ?, " +
        "    used_data_kb = ?, used_voice_sec = ?, throttle_kbps = ?, status = ?, " +
        "    last_tower_id = ?, last_country = ?, last_event_ts = ? " +
        "WHERE subscriber_id = ?;"
    );

    public final SQLStmt insertSession = new SQLStmt(
        "INSERT INTO active_sessions VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 'ACTIVE', ?, ?, ?);"
    );

    public final SQLStmt insertCdr = new SQLStmt(
        "INSERT INTO cdr_events VALUES (?, ?, ?, 'CCR-I', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public final SQLStmt insertWindowEvent = new SQLStmt(
        "INSERT INTO usage_window_events VALUES (?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public final SQLStmt insertAlert = new SQLStmt(
        "INSERT INTO policy_alerts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public final SQLStmt exportPolicyEvent = new SQLStmt(
        "INSERT INTO policy_event_stream VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public VoltTable run(
            long subscriberId,
            String eventId,
            String sessionId,
            String serviceType,
            String towerId,
            long requestedUnits) throws VoltAbortException {

        final TimestampType now = new TimestampType(getTransactionTime());
        final long nowMs = getTransactionTime().getTime();
        final TimestampType windowStart = new TimestampType((nowMs - 60_000L) * 1000L);

        // Batch 1: single-partition subscriber read + replicated reference reads + TTL window check
        voltQueueSQL(getSubscriber, subscriberId);
        voltQueueSQL(getTower, towerId);
        voltQueueSQL(getRules);
        voltQueueSQL(getWindowStats, subscriberId, windowStart);
        voltQueueSQL(getRecentCountries, subscriberId, windowStart);
        VoltTable[] batch1 = voltExecuteSQL();

        VoltTable subTbl = batch1[0];
        if (!subTbl.advanceRow()) {
            throw new VoltAbortException("Subscriber not found: " + subscriberId);
        }

        String planId = subTbl.getString("plan_id");
        long walletMicros = subTbl.getLong("wallet_micros");
        long dataQuotaKb = subTbl.getLong("data_quota_kb");
        long voiceQuotaSec = subTbl.getLong("voice_quota_sec");
        long usedDataKb = subTbl.getLong("used_data_kb");
        long usedVoiceSec = subTbl.getLong("used_voice_sec");
        int roamingEnabled = (int) subTbl.getLong("roaming_enabled");
        int throttleKbps = (int) subTbl.getLong("throttle_kbps");
        String status = subTbl.getString("status");

        VoltTable towerTbl = batch1[1];
        if (!towerTbl.advanceRow()) {
            throw new VoltAbortException("Cell tower not found: " + towerId);
        }
        String countryCode = towerTbl.getString("country_code");
        int isRoaming = (int) towerTbl.getLong("is_roaming");

        VoltTable rulesTbl = batch1[2];
        long burstThrottleThreshold = Long.MAX_VALUE;
        long burstBlockThreshold = Long.MAX_VALUE;
        boolean checkImpossibleTravel = false;
        boolean applyRoamingSurcharge = false;
        boolean roamingBlockAll = false;
        long lowBalanceThreshold = -1L;

        while (rulesTbl.advanceRow()) {
            String cond = rulesTbl.getString("condition_type");
            String action = rulesTbl.getString("action");
            String ruleSvc = rulesTbl.getString("service_type");
            long threshold = rulesTbl.getLong("threshold_value");
            if (!"ALL".equals(ruleSvc) && !ruleSvc.equals(serviceType)) {
                continue;
            }
            if ("BURST_EVENTS".equals(cond) && "THROTTLE".equals(action)) {
                burstThrottleThreshold = Math.min(burstThrottleThreshold, threshold);
            } else if ("BURST_EVENTS".equals(cond) && "BLOCK".equals(action)) {
                burstBlockThreshold = Math.min(burstBlockThreshold, threshold);
            } else if ("IMPOSSIBLE_TRAVEL".equals(cond)) {
                checkImpossibleTravel = true;
            } else if ("ROAMING_CHECK".equals(cond)) {
                applyRoamingSurcharge = true;
            } else if ("ROAMING_BLOCK".equals(cond)) {
                roamingBlockAll = true;
            } else if ("LOW_BALANCE".equals(cond)) {
                lowBalanceThreshold = threshold;
            }
        }

        VoltTable winTbl = batch1[3];
        long windowCount = 0L;
        long windowUnits = 0L;
        if (winTbl.advanceRow()) {
            windowCount = winTbl.getLong("event_cnt");
            windowUnits = winTbl.getLong("total_units");
        }

        String prevCountry = null;
        String prevTower = null;
        VoltTable recentTbl = batch1[4];
        if (recentTbl.advanceRow()) {
            prevCountry = recentTbl.getString("country_code");
            prevTower = recentTbl.getString("tower_id");
        }

        // Batch 2: local replicated tariff lookup
        voltQueueSQL(getPlan, planId);
        VoltTable planTbl = voltExecuteSQL()[0];
        if (!planTbl.advanceRow()) {
            throw new VoltAbortException("Tariff plan not found: " + planId);
        }
        long dataRateMicrosMb = planTbl.getLong("data_rate_micros_mb");
        long voiceRateMicrosSec = planTbl.getLong("voice_rate_micros_sec");
        int roamMultBps = (int) planTbl.getLong("roam_multiplier_bps");
        int planThrottleKbps = (int) planTbl.getLong("throttle_kbps");

        // Compute integer charge in micros (zero floating-point rounding drift!)
        long baseChargeMicros;
        if ("DATA".equals(serviceType)) {
            baseChargeMicros = (requestedUnits * dataRateMicrosMb) / 1024L;
        } else {
            baseChargeMicros = requestedUnits * voiceRateMicrosSec;
        }
        if (baseChargeMicros < 1000L && requestedUnits > 0L) {
            baseChargeMicros = 1000L;
        }
        long effectiveCharge = baseChargeMicros;
        if (isRoaming == 1 && applyRoamingSurcharge) {
            effectiveCharge = (baseChargeMicros * roamMultBps) / 10000L;
        }

        // Evaluate PCRF rules in priority order
        String decision = "GRANTED";
        String reason = "OK";
        String alertType = null;
        String alertSeverity = null;
        String alertAction = null;
        String alertDetails = null;
        String qosClass = "DATA".equals(serviceType) ? "5QI-9" : "5QI-1";
        long grantedUnits = requestedUnits;
        long chargeMicros = effectiveCharge;
        int newThrottle = 0;
        String newStatus = "ACTIVE";

        long nextWindowCount = windowCount + 1L;

        if (isRoaming == 1 && (roamingBlockAll || roamingEnabled == 0)) {
            decision = "BLOCKED_POLICY";
            reason = "ROAMING_BLOCK";
            grantedUnits = 0L;
            chargeMicros = 0L;
            qosClass = "BLOCKED";
            alertType = "ROAMING_BLOCK";
            alertSeverity = "HIGH";
            alertAction = "BLOCK";
            alertDetails = "Roaming denied at tower " + towerId + " (" + countryCode + ") by PCRF rule ROAMING_BLOCK";
        } else if (checkImpossibleTravel && prevCountry != null && !prevCountry.equals(countryCode)) {
            decision = "BLOCKED_POLICY";
            reason = "IMPOSSIBLE_TRAVEL:" + prevCountry + "->" + countryCode;
            grantedUnits = 0L;
            chargeMicros = 0L;
            qosClass = "BLOCKED";
            alertType = "IMPOSSIBLE_TRAVEL";
            alertSeverity = "CRITICAL";
            alertAction = "BLOCK";
            alertDetails = "SIM switched " + prevTower + " (" + prevCountry + ") -> " + towerId + " (" + countryCode + ") inside 60s TTL window";
        } else if (nextWindowCount > burstBlockThreshold) {
            decision = "BLOCKED_POLICY";
            reason = "BURST_BLOCK:cnt=" + nextWindowCount;
            grantedUnits = 0L;
            chargeMicros = 0L;
            qosClass = "BLOCKED";
            newStatus = "THROTTLED";
            newThrottle = planThrottleKbps;
            alertType = "BURST_STORM";
            alertSeverity = "CRITICAL";
            alertAction = "BLOCK";
            alertDetails = "Subscriber exceeded severe 60s burst limit (" + nextWindowCount + " > " + burstBlockThreshold + " events)";
        } else if ("DATA".equals(serviceType) && dataQuotaKb < requestedUnits) {
            if (dataQuotaKb > 0L) {
                grantedUnits = dataQuotaKb;
                chargeMicros = (grantedUnits * dataRateMicrosMb) / 1024L;
                decision = "GRANTED_THROTTLED";
                reason = "PARTIAL_QUOTA";
                newThrottle = planThrottleKbps;
                newStatus = "THROTTLED";
                qosClass = "THROTTLED";
            } else {
                decision = "REJECTED_QUOTA";
                reason = "DATA_QUOTA_EXHAUSTED";
                grantedUnits = 0L;
                chargeMicros = 0L;
                qosClass = "BLOCKED";
            }
            alertType = "QUOTA_EXHAUSTED";
            alertSeverity = "HIGH";
            alertAction = grantedUnits > 0L ? "THROTTLE" : "BLOCK";
            alertDetails = "Data quota exhausted; remaining=" + dataQuotaKb + " KB";
        } else if ("VOICE".equals(serviceType) && voiceQuotaSec < requestedUnits) {
            decision = "REJECTED_QUOTA";
            reason = "VOICE_QUOTA_EXHAUSTED";
            grantedUnits = 0L;
            chargeMicros = 0L;
            qosClass = "BLOCKED";
            alertType = "QUOTA_EXHAUSTED";
            alertSeverity = "HIGH";
            alertAction = "BLOCK";
            alertDetails = "Voice quota exhausted; remaining=" + voiceQuotaSec + " sec";
        } else if (walletMicros < chargeMicros) {
            decision = "REJECTED_QUOTA";
            reason = "INSUFFICIENT_WALLET";
            grantedUnits = 0L;
            chargeMicros = 0L;
            qosClass = "BLOCKED";
            alertType = "LOW_BALANCE";
            alertSeverity = "HIGH";
            alertAction = "BLOCK";
            alertDetails = "Wallet balance " + walletMicros + " micros below required " + effectiveCharge;
        } else {
            // Granted — check throttle / surcharge modifiers
            if (nextWindowCount > burstThrottleThreshold) {
                decision = "GRANTED_THROTTLED";
                reason = "BURST_THROTTLE:cnt=" + nextWindowCount;
                newThrottle = planThrottleKbps;
                newStatus = "THROTTLED";
                qosClass = "THROTTLED";
                alertType = "BURST_STORM";
                alertSeverity = "MEDIUM";
                alertAction = "THROTTLE";
                alertDetails = "60s TTL window hit " + nextWindowCount + " events (> " + burstThrottleThreshold + "); QoS throttled to " + planThrottleKbps + " kbps";
            } else if (lowBalanceThreshold > 0L && (walletMicros - chargeMicros) < lowBalanceThreshold && "DATA".equals(serviceType)) {
                decision = "GRANTED_THROTTLED";
                reason = "LOW_BALANCE_GUARD";
                newThrottle = planThrottleKbps;
                newStatus = "THROTTLED";
                qosClass = "THROTTLED";
                alertType = "LOW_BALANCE";
                alertSeverity = "LOW";
                alertAction = "THROTTLE";
                alertDetails = "Balance after reservation fell below guard threshold; QoS throttled to " + planThrottleKbps + " kbps";
            } else if (isRoaming == 1 && applyRoamingSurcharge) {
                decision = "ROAMING_SURCHARGE";
                reason = "ROAM_" + (roamMultBps / 100.0) + "%";
                alertType = "ROAMING_SURCHARGE";
                alertSeverity = "LOW";
                alertAction = "SURCHARGE";
                alertDetails = "Foreign tower " + towerId + " (" + countryCode + ") applied " + roamMultBps + " bps multiplier";
            }
        }

        // Apply atomic state updates
        long newWallet = walletMicros - chargeMicros;
        long newDataQuota = dataQuotaKb;
        long newVoiceQuota = voiceQuotaSec;
        long newUsedData = usedDataKb;
        long newUsedVoice = usedVoiceSec;

        if (grantedUnits > 0L) {
            if ("DATA".equals(serviceType)) {
                newDataQuota -= grantedUnits;
                newUsedData += grantedUnits;
            } else {
                newVoiceQuota -= grantedUnits;
                newUsedVoice += grantedUnits;
            }
        }

        // Always record in 60s TTL window so burst & impossible travel rules track attempts
        voltQueueSQL(insertWindowEvent, subscriberId, eventId, towerId, countryCode, serviceType, requestedUnits, (byte) isRoaming, now);
        voltQueueSQL(updateSubscriber, newWallet, newDataQuota, newVoiceQuota, newUsedData, newUsedVoice,
            newThrottle, newStatus, towerId, countryCode, now, subscriberId);
        voltQueueSQL(insertCdr, eventId, subscriberId, sessionId, serviceType, towerId, countryCode,
            requestedUnits, grantedUnits, chargeMicros, newWallet, decision, reason, now);

        if (grantedUnits > 0L) {
            voltQueueSQL(insertSession, sessionId, subscriberId, serviceType, towerId, countryCode,
                grantedUnits, chargeMicros, qosClass, now, now);
        }

        byte exported = 0;
        if (alertType != null) {
            String alertId = "ALT-" + eventId;
            exported = 1;
            voltQueueSQL(insertAlert, alertId, subscriberId, sessionId, alertType, alertSeverity,
                alertAction, towerId, countryCode, alertDetails, exported, now);
            voltQueueSQL(exportPolicyEvent, alertId, subscriberId, sessionId, alertType, alertSeverity,
                alertAction, towerId, countryCode, alertDetails, now);
        }

        voltExecuteSQL(true);

        VoltTable result = new VoltTable(
            new VoltTable.ColumnInfo("event_id", VoltType.STRING),
            new VoltTable.ColumnInfo("session_id", VoltType.STRING),
            new VoltTable.ColumnInfo("subscriber_id", VoltType.BIGINT),
            new VoltTable.ColumnInfo("decision", VoltType.STRING),
            new VoltTable.ColumnInfo("policy_reason", VoltType.STRING),
            new VoltTable.ColumnInfo("qos_class", VoltType.STRING),
            new VoltTable.ColumnInfo("granted_units", VoltType.BIGINT),
            new VoltTable.ColumnInfo("charge_micros", VoltType.BIGINT),
            new VoltTable.ColumnInfo("balance_after_micros", VoltType.BIGINT),
            new VoltTable.ColumnInfo("window_event_count", VoltType.BIGINT),
            new VoltTable.ColumnInfo("window_units", VoltType.BIGINT),
            new VoltTable.ColumnInfo("exported", VoltType.TINYINT),
            new VoltTable.ColumnInfo("country_code", VoltType.STRING),
            new VoltTable.ColumnInfo("status", VoltType.STRING)
        );
        result.addRow(
            eventId, sessionId, subscriberId, decision, reason, qosClass,
            grantedUnits, chargeMicros, newWallet, nextWindowCount, windowUnits + requestedUnits,
            exported, countryCode, newStatus
        );
        return result;
    }
}
