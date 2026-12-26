package com.volttel.model;

import java.util.List;
import java.util.Map;

public final class Models {
    private Models() {}

    public record ReserveRequest(
        long subscriberId,
        String serviceType,
        String towerId,
        long requestedUnits,
        String eventId,
        String sessionId
    ) {}

    public record ReserveResult(
        String eventId,
        String sessionId,
        long subscriberId,
        String decision,
        String policyReason,
        String qosClass,
        long grantedUnits,
        long chargeMicros,
        long balanceAfterMicros,
        long windowEventCount,
        long windowUnits,
        boolean exported,
        String countryCode,
        String status,
        long latencyUs,
        int partitionHint,
        String engineMode
    ) {}

    public record CommitResult(
        String sessionId,
        long consumedUnits,
        long refundUnits,
        long refundMicros,
        long balanceAfterMicros,
        long latencyUs
    ) {}

    public record TransferResult(
        String eventId,
        String status,
        long fromSubscriberId,
        long toSubscriberId,
        long fromBalanceMicros,
        long toBalanceMicros,
        long latencyUs,
        String engineMode
    ) {}

    public record PolicyRule(
        String ruleId,
        String ruleName,
        String serviceType,
        String conditionType,
        long thresholdValue,
        String action,
        boolean enabled,
        String description
    ) {}

    public record CellTower(
        String towerId,
        String region,
        String countryCode,
        boolean isRoaming,
        int maxMbps
    ) {}

    public record TariffPlan(
        String planId,
        String planName,
        long dataRateMicrosMb,
        long voiceRateMicrosSec,
        int roamMultiplierBps,
        int throttleKbps,
        String priorityTier
    ) {}

    public record SubscriberRow(
        long subscriberId,
        String msisdn,
        String fullName,
        String planId,
        long walletMicros,
        long dataQuotaKb,
        long voiceQuotaSec,
        String status,
        int throttleKbps,
        String lastTowerId,
        String lastCountry
    ) {}

    public record SqlResult(
        List<String> columns,
        List<List<Object>> rows,
        long latencyUs,
        int rowCount,
        String error
    ) {}

    public record ClusterStatus(
        String mode,
        String version,
        String edition,
        List<String> hosts,
        int hostCount,
        int partitionCount,
        int kfactor,
        boolean connected,
        List<Map<String, Object>> partitionStats,
        List<Map<String, Object>> nodes
    ) {}

    public record BenchmarkResult(
        String label,
        int totalRequests,
        int concurrency,
        int multiPartPct,
        int hotKeyPct,
        double durationSec,
        double tps,
        long p50Us,
        long p95Us,
        long p99Us,
        long avgUs,
        long spAvgUs,
        long mpAvgUs,
        Map<String, Long> decisions,
        List<Integer> partitionDistribution,
        long errors,
        long completedAtMs
    ) {}

    public record StreamEvent(
        String alertId,
        long subscriberId,
        String sessionId,
        String alertType,
        String severity,
        String action,
        String towerId,
        String countryCode,
        String details,
        String createdTs,
        String source,
        String signature
    ) {}
}
