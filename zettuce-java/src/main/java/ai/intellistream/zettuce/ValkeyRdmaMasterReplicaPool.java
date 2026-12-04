package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Standalone Master-Replica connection pool supporting {@link ReadFrom} routing with either explicit replica endpoints
 * or automatic {@code INFO REPLICATION} discovery (without Sentinel).
 * <p>
 * Thread-safe.
 *
 * @since 1.0
 */
public final class ValkeyRdmaMasterReplicaPool implements AutoCloseable {

    private record NodePool(ValkeyRdmaSentinel.HostPort endpoint, ValkeyRdmaPool pool, AtomicLong ewmaNanos) {
    }

    private final RdmaConnectionOptions options;

    private final int maxTotalPerNode;

    private final int maxIdlePerNode;

    private final Duration borrowTimeout;

    private final Duration idleTimeout;

    private final NodePool masterNode;

    private final Object topoLock = new Object();

    private volatile List<NodePool> replicaNodes = List.of();

    private volatile ReadFrom readFrom;

    private final AtomicLong rrCounter = new AtomicLong(0L);

    private volatile boolean closed;

    /**
     * Create a Master-Replica pool with explicit static replicas.
     */
    public ValkeyRdmaMasterReplicaPool(ValkeyRdmaSentinel.HostPort master, List<ValkeyRdmaSentinel.HostPort> replicas,
            RdmaConnectionOptions options, int maxTotalPerNode) {
        Preconditions.notNull(master, "master must not be null");
        Preconditions.isTrue(maxTotalPerNode > 0, "maxTotalPerNode must be positive");
        this.options = options != null ? options : RdmaConnectionOptions.defaults();
        this.readFrom = this.options.getReadFrom();
        this.maxTotalPerNode = maxTotalPerNode;
        this.maxIdlePerNode = maxTotalPerNode;
        this.borrowTimeout = Duration.ofSeconds(5);
        this.idleTimeout = Duration.ofSeconds(60);
        this.masterNode = new NodePool(master, createNodePool(master, false), new AtomicLong(0L));
        if (replicas != null && !replicas.isEmpty()) {
            applyReplicas(replicas, false);
        }
    }

    /**
     * Create a Master-Replica pool and automatically discover online replicas via {@code INFO REPLICATION} on the master.
     */
    public static ValkeyRdmaMasterReplicaPool discoverFromMaster(String masterHost, int masterPort,
            RdmaConnectionOptions options, int maxTotalPerNode) {
        ValkeyRdmaMasterReplicaPool pool = new ValkeyRdmaMasterReplicaPool(
                new ValkeyRdmaSentinel.HostPort(masterHost, masterPort), List.of(), options, maxTotalPerNode);
        try {
            pool.refreshReplicas();
            return pool;
        } catch (Throwable t) {
            pool.close();
            throw t;
        }
    }

    public ReadFrom getReadFrom() {
        return readFrom;
    }

    public void setReadFrom(ReadFrom readFrom) {
        Preconditions.notNull(readFrom, "readFrom must not be null");
        this.readFrom = readFrom;
    }

    public ValkeyRdmaSentinel.HostPort master() {
        return masterNode.endpoint();
    }

    public List<ValkeyRdmaSentinel.HostPort> replicas() {
        List<NodePool> reps = this.replicaNodes;
        List<ValkeyRdmaSentinel.HostPort> out = new ArrayList<>(reps.size());
        for (NodePool r : reps) {
            out.add(r.endpoint());
        }
        return out;
    }

    /** Query {@code INFO REPLICATION} on the master and update the online replica pool set. */
    public List<ValkeyRdmaSentinel.HostPort> refreshReplicas() {
        ensureOpen();
        Object raw;
        try (ValkeyRdmaConnection conn = masterNode.pool().borrow()) {
            raw = conn.execute("INFO", "REPLICATION");
        }
        List<ValkeyRdmaSentinel.HostPort> discovered = parseInfoReplication(raw != null ? raw.toString() : "");
        applyReplicas(discovered, true);
        return discovered;
    }

    static List<ValkeyRdmaSentinel.HostPort> parseInfoReplication(String info) {
        List<ValkeyRdmaSentinel.HostPort> out = new ArrayList<>();
        if (info == null || info.isEmpty()) {
            return out;
        }
        for (String line : info.split("\\r?\\n")) {
            if (!line.startsWith("slave")) {
                continue;
            }
            int colon = line.indexOf(':');
            if (colon < 0) {
                continue;
            }
            String ip = null;
            int port = 0;
            String state = null;
            for (String part : line.substring(colon + 1).split(",")) {
                int eq = part.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                String k = part.substring(0, eq).trim();
                String v = part.substring(eq + 1).trim();
                if ("ip".equals(k)) {
                    ip = v;
                } else if ("port".equals(k)) {
                    try {
                        port = Integer.parseInt(v);
                    } catch (NumberFormatException ignored) {
                        port = 0;
                    }
                } else if ("state".equals(k)) {
                    state = v;
                }
            }
            if (ip != null && !ip.isEmpty() && port > 0 && port <= 65535
                    && (state == null || "online".equalsIgnoreCase(state))) {
                out.add(new ValkeyRdmaSentinel.HostPort(ip, port));
            }
        }
        return out;
    }

    public <T> T withMaster(Function<ValkeyRdmaConnection, T> action) {
        ensureOpen();
        try (ValkeyRdmaConnection c = masterNode.pool().borrow()) {
            return action.apply(c);
        }
    }

    private static boolean isRetryableReplicaError(String msg) {
        return msg != null && (msg.startsWith("LOADING") || msg.startsWith("MASTERDOWN"));
    }

    public <T> T withRead(Function<ValkeyRdmaConnection, T> action) {
        ensureOpen();
        ReadFrom rf = this.readFrom;
        List<NodePool> candidates = buildReadCandidates(rf, this.masterNode, this.replicaNodes);
        RuntimeException lastErr = null;
        for (NodePool cand : candidates) {
            try (ValkeyRdmaConnection c = cand.pool().borrow()) {
                long t0 = rf == ReadFrom.LOWEST_LATENCY ? System.nanoTime() : 0L;
                T res = action.apply(c);
                if (rf == ReadFrom.LOWEST_LATENCY) {
                    recordRtt(cand, System.nanoTime() - t0);
                }
                return res;
            } catch (ValkeyCommandException e) {
                if (cand != masterNode && isRetryableReplicaError(e.getMessage())) {
                    cand.ewmaNanos().set(10_000_000_000L);
                    lastErr = e;
                    continue;
                }
                throw e;
            } catch (RdmaException e) {
                cand.ewmaNanos().set(10_000_000_000L);
                lastErr = e;
            }
        }
        if (lastErr != null) {
            throw lastErr;
        }
        throw new RdmaException("No nodes available for read");
    }

    public String get(String key) {
        return withRead(c -> c.get(key));
    }

    public String set(String key, String value) {
        return withMaster(c -> c.set(key, value));
    }

    public long del(String key) {
        return withMaster(c -> c.del(key));
    }

    private List<NodePool> buildReadCandidates(ReadFrom rf, NodePool m, List<NodePool> reps) {
        int rsz = reps.size();
        if (rf == ReadFrom.MASTER) {
            return List.of(m);
        }
        if (rf == ReadFrom.REPLICA) {
            if (rsz == 0) {
                throw new RdmaException("No online replicas available under ReadFrom.REPLICA");
            }
            int start = (int) Math.floorMod(rrCounter.getAndIncrement(), rsz);
            List<NodePool> out = new ArrayList<>(rsz);
            for (int i = 0; i < rsz; i++) {
                out.add(reps.get((start + i) % rsz));
            }
            return out;
        }
        if (rf == ReadFrom.MASTER_PREFERRED) {
            List<NodePool> out = new ArrayList<>(1 + rsz);
            out.add(m);
            if (rsz > 0) {
                int start = (int) Math.floorMod(rrCounter.getAndIncrement(), rsz);
                for (int i = 0; i < rsz; i++) {
                    out.add(reps.get((start + i) % rsz));
                }
            }
            return out;
        }
        if (rf == ReadFrom.REPLICA_PREFERRED) {
            List<NodePool> out = new ArrayList<>(1 + rsz);
            if (rsz > 0) {
                int start = (int) Math.floorMod(rrCounter.getAndIncrement(), rsz);
                for (int i = 0; i < rsz; i++) {
                    out.add(reps.get((start + i) % rsz));
                }
            }
            out.add(m);
            return out;
        }
        List<NodePool> all = new ArrayList<>(1 + rsz);
        all.add(m);
        all.addAll(reps);
        if (rf == ReadFrom.ANY) {
            int start = (int) Math.floorMod(rrCounter.getAndIncrement(), all.size());
            List<NodePool> out = new ArrayList<>(all.size());
            for (int i = 0; i < all.size(); i++) {
                out.add(all.get((start + i) % all.size()));
            }
            return out;
        }
        long tick = rrCounter.getAndIncrement();
        int firstIdx = 0;
        if ((tick & 15L) == 0L) {
            firstIdx = (int) Math.floorMod(tick >>> 4, all.size());
        } else {
            long bestRtt = Long.MAX_VALUE;
            for (int i = 0; i < all.size(); i++) {
                long rtt = all.get(i).ewmaNanos().get();
                if (rtt == 0L) {
                    firstIdx = i;
                    break;
                }
                if (rtt < bestRtt) {
                    bestRtt = rtt;
                    firstIdx = i;
                }
            }
        }
        List<NodePool> out = new ArrayList<>(all.size());
        out.add(all.get(firstIdx));
        for (int i = 0; i < all.size(); i++) {
            if (i != firstIdx) {
                out.add(all.get(i));
            }
        }
        return out;
    }

    private static void recordRtt(NodePool np, long sampleNanos) {
        long clamped = Math.max(1L, sampleNanos);
        long prev = np.ewmaNanos().get();
        np.ewmaNanos().set((prev == 0L || prev >= 10_000_000_000L) ? clamped : ((prev * 7L + clamped) / 8L));
    }

    private ValkeyRdmaPool createNodePool(ValkeyRdmaSentinel.HostPort ep, boolean applyPortOffset) {
        int rawPort = ep.port();
        int effectivePort = rawPort;
        if (applyPortOffset && options.getRdmaPortOffset() != 0) {
            int mapped = rawPort + options.getRdmaPortOffset();
            if (mapped > 0 && mapped <= 65535) {
                effectivePort = mapped;
            }
        }
        return new ValkeyRdmaPool(ValkeyRdmaClient.create(ep.host(), effectivePort, options),
                maxIdlePerNode, maxTotalPerNode, borrowTimeout, idleTimeout);
    }

    private void applyReplicas(List<ValkeyRdmaSentinel.HostPort> newReps, boolean applyPortOffset) {
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (closed) {
                return;
            }
            Map<ValkeyRdmaSentinel.HostPort, NodePool> existing = new LinkedHashMap<>();
            for (NodePool rp : replicaNodes) {
                existing.put(rp.endpoint(), rp);
            }
            List<NodePool> next = new ArrayList<>(newReps.size());
            for (ValkeyRdmaSentinel.HostPort ep : newReps) {
                if (ep.equals(masterNode.endpoint())) {
                    continue;
                }
                NodePool reused = existing.remove(ep);
                if (reused == null) {
                    reused = new NodePool(ep, createNodePool(ep, applyPortOffset), new AtomicLong(0L));
                }
                next.add(reused);
            }
            for (NodePool obs : existing.values()) {
                toClose.add(obs.pool());
            }
            this.replicaNodes = List.copyOf(next);
        }
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new RdmaException("ValkeyRdmaMasterReplicaPool is closed");
        }
    }

    @Override
    public void close() {
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (closed) {
                return;
            }
            closed = true;
            toClose.add(masterNode.pool());
            for (NodePool rp : replicaNodes) {
                toClose.add(rp.pool());
            }
            replicaNodes = List.of();
        }
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

}
