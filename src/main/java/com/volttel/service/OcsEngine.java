package com.volttel.service;

import com.volttel.model.Models.*;

import java.util.Map;

public interface OcsEngine {
    String mode();
    ReserveResult reserveQuota(ReserveRequest req);
    CommitResult commitUsage(long subscriberId, String eventId, String sessionId, long actualUnits);
    TransferResult transferFamilyQuota(String eventId, long fromId, long toId, long amountMicros, long quotaKb);
    PolicyRule togglePolicyRule(String ruleId, boolean enabled, long thresholdValue);
    Map<String, Object> topUpSubscriber(long subscriberId, long addMicros, long addDataKb, long addVoiceSec);
    Map<String, Object> getSubscriberInspector(long subscriberId);
    Map<String, Object> getNetworkSnapshot();
    Map<String, Object> getRecentEvents();
    SqlResult runAdHocSql(String sql);
    ClusterStatus getClusterStatus();
    int partitionCount();
    default int partitionHint(long subscriberId) {
        int pc = Math.max(1, partitionCount());
        return (int) Math.floorMod(subscriberId * 2654435761L, pc);
    }
    default void close() {}
}
