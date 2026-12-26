package com.volttel.service;

import com.volttel.model.Models.*;

import java.util.List;
import java.util.Map;

/**
 * Automatically connects to live VoltDB 15.2.0 when reachable; otherwise falls back cleanly
 * to SimulatedOcsEngine (DEMO_MODE) so the UI always boots cleanly for previewing.
 */
public class HybridOcsEngine implements OcsEngine {

    private final List<String> hosts;
    private volatile OcsEngine delegate;
    private volatile String lastConnectError;

    public HybridOcsEngine(List<String> hosts, EventStreamBridge streamBridge) {
        this.hosts = hosts;
        try {
            this.delegate = new VoltDbOcsEngine(hosts);
            System.out.println("✔ Connected to LIVE VoltDB cluster at " + hosts + " (" + delegate.getClusterStatus().version() + ")");
        } catch (Exception e) {
            this.lastConnectError = e.getMessage();
            this.delegate = new SimulatedOcsEngine(streamBridge);
            System.out.println("ℹ VoltDB unreachable (" + e.getMessage() + ") — running in DEMO_MODE in-memory preview.");
        }
    }

    public String getLastConnectError() { return lastConnectError; }

    public synchronized ClusterStatus reconnect(EventStreamBridge streamBridge) {
        try {
            VoltDbOcsEngine live = new VoltDbOcsEngine(hosts);
            OcsEngine old = this.delegate;
            this.delegate = live;
            this.lastConnectError = null;
            if (old != null && !(old instanceof SimulatedOcsEngine)) old.close();
            return live.getClusterStatus();
        } catch (Exception e) {
            this.lastConnectError = e.getMessage();
            return delegate.getClusterStatus();
        }
    }

    @Override public String mode() { return delegate.mode(); }
    @Override public ReserveResult reserveQuota(ReserveRequest req) { return delegate.reserveQuota(req); }
    @Override public CommitResult commitUsage(long s, String e, String ss, long u) { return delegate.commitUsage(s, e, ss, u); }
    @Override public TransferResult transferFamilyQuota(String e, long f, long t, long a, long q) { return delegate.transferFamilyQuota(e, f, t, a, q); }
    @Override public PolicyRule togglePolicyRule(String id, boolean en, long th) { return delegate.togglePolicyRule(id, en, th); }
    @Override public Map<String, Object> topUpSubscriber(long s, long m, long d, long v) { return delegate.topUpSubscriber(s, m, d, v); }
    @Override public Map<String, Object> getSubscriberInspector(long s) { return delegate.getSubscriberInspector(s); }
    @Override public Map<String, Object> getNetworkSnapshot() { return delegate.getNetworkSnapshot(); }
    @Override public Map<String, Object> getRecentEvents() { return delegate.getRecentEvents(); }
    @Override public SqlResult runAdHocSql(String sql) { return delegate.runAdHocSql(sql); }
    @Override public ClusterStatus getClusterStatus() { return delegate.getClusterStatus(); }
    @Override public int partitionCount() { return delegate.partitionCount(); }
    @Override public void close() { if (delegate != null) delegate.close(); }
}
