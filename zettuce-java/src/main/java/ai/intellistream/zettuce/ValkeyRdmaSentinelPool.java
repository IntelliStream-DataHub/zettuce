package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Managed Valkey Sentinel failover &amp; read-from-replicas connection pool.
 * <p>
 * Backed by a live {@link ValkeyRdmaSentinelWatcher}: whenever Sentinel promotes a new master ({@code +switch-master})
 * or updates the healthy replica set, this pool automatically closes the old master pool, opens a pool against the new
 * master, updates per-replica pools, and routes read operations according to {@link ReadFrom}.
 * <p>
 * Thread-safe.
 *
 * @since 1.0
 */
public final class ValkeyRdmaSentinelPool implements AutoCloseable {

    private record NodePool(ValkeyRdmaSentinel.HostPort endpoint, ValkeyRdmaPool pool, AtomicLong ewmaNanos) {
    }

    private final ValkeyRdmaSentinelWatcher watcher;

    private final RdmaConnectionOptions options;

    private final int maxTotalPerNode;

    private final int maxIdlePerNode;

    private final Duration borrowTimeout;

    private final Duration idleTimeout;

    private volatile ReadFrom readFrom;

    private final Object topoLock = new Object();

    private volatile long appliedGeneration = -1L;

    private volatile NodePool masterNode;

    private volatile List<NodePool> replicaNodes = List.of();

    private final AtomicLong rrCounter = new AtomicLong(0L);

    private volatile boolean closed;

    public ValkeyRdmaSentinelPool(List<ValkeyRdmaSentinel.HostPort> sentinels, String masterName,
            RdmaConnectionOptions options, int maxTotalPerNode) {
        this(sentinels, masterName, Duration.ofSeconds(5), options, maxTotalPerNode, maxTotalPerNode,
                Duration.ofSeconds(5), Duration.ofSeconds(60), null, null, null, null);
    }

    public ValkeyRdmaSentinelPool(List<ValkeyRdmaSentinel.HostPort> sentinels, String masterName, Duration pollInterval,
            RdmaConnectionOptions options, int maxTotalPerNode, int maxIdlePerNode, Duration borrowTimeout,
            Duration idleTimeout, String sentinelUsername, String sentinelPassword, TlsOptions sentinelTls,
            CredentialsProvider sentinelCredentialsProvider) {
        Preconditions.isTrue(maxTotalPerNode > 0, "maxTotalPerNode must be positive");
        this.options = options != null ? options : RdmaConnectionOptions.defaults();
        this.readFrom = this.options.getReadFrom() != null ? this.options.getReadFrom() : ReadFrom.MASTER;
        this.maxTotalPerNode = maxTotalPerNode;
        this.maxIdlePerNode = Math.max(1, Math.min(maxIdlePerNode, maxTotalPerNode));
        this.borrowTimeout = borrowTimeout != null ? borrowTimeout : Duration.ofSeconds(5);
        this.idleTimeout = idleTimeout != null ? idleTimeout : Duration.ofSeconds(60);
        this.watcher = ValkeyRdmaSentinelWatcher.start(sentinels, masterName, pollInterval, this.options,
                sentinelUsername, sentinelPassword, sentinelTls, sentinelCredentialsProvider);
        try {
            reconcileTopology();
        } catch (Throwable t) {
            try {
                this.watcher.close();
            } catch (Throwable ignored) {
            }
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

    public ValkeyRdmaSentinel.HostPort currentMaster() {
        reconcileIfNeeded();
        NodePool m = masterNode;
        return m != null ? m.endpoint() : watcher.currentMaster();
    }

    public List<ValkeyRdmaSentinel.HostPort> replicas() {
        reconcileIfNeeded();
        List<NodePool> reps = replicaNodes;
        List<ValkeyRdmaSentinel.HostPort> out = new ArrayList<>(reps.size());
        for (NodePool r : reps) {
            out.add(r.endpoint());
        }
        return out;
    }

    public long topologyGeneration() {
        return watcher.generation();
    }

    public void refreshTopology() {
        watcher.refresh();
        reconcileTopology();
    }

    /** Borrow a connection lease to the current Sentinel master. */
    public ValkeyRdmaConnection borrowMaster() {
        ensureOpen();
        reconcileIfNeeded();
        for (int attempt = 0; attempt < 2; attempt++) {
            NodePool m = masterNode;
            if (m == null) {
                throw new RdmaException("No active Sentinel master available");
            }
            try {
                return m.pool().borrow();
            } catch (RdmaException e) {
                if (attempt == 0) {
                    reconcileTopology();
                    if (masterNode != null && masterNode != m) {
                        continue;
                    }
                }
                throw e;
            }
        }
        throw new RdmaException("No active Sentinel master available");
    }

    /** Borrow a connection lease selected according to the configured {@link ReadFrom} policy. */
    public ValkeyRdmaConnection borrowForRead() {
        ensureOpen();
        reconcileIfNeeded();
        ReadFrom rf = this.readFrom;
        NodePool masterRef = this.masterNode;
        List<NodePool> candidates = buildReadCandidates(rf, masterRef, this.replicaNodes);
        RdmaException lastErr = null;
        for (NodePool cand : candidates) {
            try {
                return cand.pool().borrow();
            } catch (RdmaException e) {
                if (cand == masterRef) {
                    reconcileTopology();
                    NodePool refreshed = this.masterNode;
                    if (refreshed != null && refreshed != masterRef) {
                        try {
                            return refreshed.pool().borrow();
                        } catch (RdmaException e2) {
                            refreshed.ewmaNanos().set(10_000_000_000L);
                            lastErr = e2;
                            continue;
                        }
                    }
                }
                cand.ewmaNanos().set(10_000_000_000L);
                lastErr = e;
            }
        }
        throw lastErr != null ? lastErr : new RdmaException("No Sentinel nodes available for read");
    }

    /** Execute a write/master action against the current master with automatic switchover retry on READONLY. */
    public <T> T withMaster(Function<ValkeyRdmaConnection, T> action) {
        ensureOpen();
        reconcileIfNeeded();
        for (int attempt = 0; attempt < 2; attempt++) {
            NodePool m = masterNode;
            if (m == null) {
                throw new RdmaException("No active Sentinel master available");
            }
            ValkeyRdmaConnection borrowed;
            try {
                borrowed = m.pool().borrow();
            } catch (RdmaException e) {
                if (attempt == 0) {
                    reconcileTopology();
                    if (masterNode != null && masterNode != m) {
                        continue;
                    }
                }
                throw e;
            }
            try (ValkeyRdmaConnection conn = borrowed) {
                return action.apply(conn);
            } catch (ValkeyCommandException e) {
                if (attempt == 0 && e.getMessage() != null && e.getMessage().startsWith("READONLY")) {
                    try {
                        watcher.refresh();
                    } catch (RuntimeException ignored) {
                    }
                    reconcileTopology();
                    continue;
                }
                throw e;
            }
        }
        throw new RdmaException("Master operation failed after failover refresh");
    }

    private static boolean isRetryableReplicaError(String msg) {
        return msg != null && (msg.startsWith("LOADING") || msg.startsWith("MASTERDOWN"));
    }

    /** Execute a read-only action routed according to {@link ReadFrom} with automatic replica/master fallback. */
    public <T> T withRead(Function<ValkeyRdmaConnection, T> action) {
        ensureOpen();
        reconcileIfNeeded();
        ReadFrom rf = this.readFrom;
        NodePool masterRef = this.masterNode;
        List<NodePool> candidates = buildReadCandidates(rf, masterRef, this.replicaNodes);
        RuntimeException lastErr = null;
        for (NodePool cand : candidates) {
            NodePool target = cand;
            ValkeyRdmaConnection borrowed;
            try {
                borrowed = target.pool().borrow();
            } catch (RdmaException e) {
                if (target == masterRef) {
                    reconcileTopology();
                    NodePool refreshed = this.masterNode;
                    if (refreshed != null && refreshed != masterRef) {
                        target = refreshed;
                        try {
                            borrowed = target.pool().borrow();
                        } catch (RdmaException e2) {
                            target.ewmaNanos().set(10_000_000_000L);
                            lastErr = e2;
                            continue;
                        }
                    } else {
                        target.ewmaNanos().set(10_000_000_000L);
                        lastErr = e;
                        continue;
                    }
                } else {
                    target.ewmaNanos().set(10_000_000_000L);
                    lastErr = e;
                    continue;
                }
            }
            try (ValkeyRdmaConnection conn = borrowed) {
                long t0 = rf == ReadFrom.LOWEST_LATENCY ? System.nanoTime() : 0L;
                T res = action.apply(conn);
                if (rf == ReadFrom.LOWEST_LATENCY) {
                    recordRtt(target, System.nanoTime() - t0);
                }
                return res;
            } catch (ValkeyCommandException e) {
                if (target != masterRef && isRetryableReplicaError(e.getMessage())) {
                    target.ewmaNanos().set(10_000_000_000L);
                    lastErr = e;
                    continue;
                }
                throw e;
            } catch (RdmaException e) {
                target.ewmaNanos().set(10_000_000_000L);
                lastErr = e;
            }
        }
        if (lastErr != null) {
            throw lastErr;
        }
        throw new RdmaException("No Sentinel nodes available for read");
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

    public long incr(String key) {
        return withMaster(c -> c.incr(key));
    }

    public String ping() {
        return withRead(ValkeyRdmaConnection::ping);
    }

    private List<NodePool> buildReadCandidates(ReadFrom rf, NodePool m, List<NodePool> reps) {
        int rsz = reps.size();
        if (rf == ReadFrom.MASTER) {
            if (m == null) {
                throw new RdmaException("No active Sentinel master available");
            }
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
            if (m != null) {
                out.add(m);
            }
            if (rsz > 0) {
                int start = (int) Math.floorMod(rrCounter.getAndIncrement(), rsz);
                for (int i = 0; i < rsz; i++) {
                    out.add(reps.get((start + i) % rsz));
                }
            }
            if (out.isEmpty()) {
                throw new RdmaException("No Sentinel nodes available");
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
            if (m != null) {
                out.add(m);
            }
            if (out.isEmpty()) {
                throw new RdmaException("No Sentinel nodes available");
            }
            return out;
        }
        List<NodePool> all = new ArrayList<>(1 + rsz);
        if (m != null) {
            all.add(m);
        }
        all.addAll(reps);
        if (all.isEmpty()) {
            throw new RdmaException("No Sentinel nodes available");
        }
        if (rf == ReadFrom.ANY) {
            int start = (int) Math.floorMod(rrCounter.getAndIncrement(), all.size());
            List<NodePool> out = new ArrayList<>(all.size());
            for (int i = 0; i < all.size(); i++) {
                out.add(all.get((start + i) % all.size()));
            }
            return out;
        }
        // LOWEST_LATENCY
        long tick = rrCounter.getAndIncrement();
        int firstIdx = 0;
        if ((tick & 15L) == 0L) {
            // Rotate periodic probe across ALL nodes so penalized or previously slow nodes recover fairly.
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
        long next = (prev == 0L || prev >= 10_000_000_000L) ? clamped : ((prev * 7L + clamped) / 8L);
        np.ewmaNanos().set(next);
    }

    private void reconcileIfNeeded() {
        if (!closed && watcher.generation() != appliedGeneration) {
            reconcileTopology();
        }
    }

    private ValkeyRdmaPool createNodePool(ValkeyRdmaSentinel.HostPort ep) {
        int rawPort = ep.port();
        int mapped = rawPort + options.getRdmaPortOffset();
        int effectivePort = (mapped > 0 && mapped <= 65535) ? mapped : rawPort;
        ValkeyRdmaClient client = ValkeyRdmaClient.create(ep.host(), effectivePort, options);
        return new ValkeyRdmaPool(client, maxIdlePerNode, maxTotalPerNode, borrowTimeout, idleTimeout);
    }

    private void reconcileTopology() {
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (closed) {
                return;
            }
            long gen = watcher.generation();
            ValkeyRdmaSentinel.HostPort mEp = watcher.currentMaster();
            List<ValkeyRdmaSentinel.HostPort> rEps = watcher.replicas();

            Map<ValkeyRdmaSentinel.HostPort, NodePool> existing = new LinkedHashMap<>();
            if (masterNode != null) {
                existing.put(masterNode.endpoint(), masterNode);
            }
            for (NodePool rp : replicaNodes) {
                existing.put(rp.endpoint(), rp);
            }

            NodePool nextMaster = existing.remove(mEp);
            if (nextMaster == null) {
                nextMaster = new NodePool(mEp, createNodePool(mEp), new AtomicLong(0L));
            }
            List<NodePool> nextReplicas = new ArrayList<>(rEps.size());
            for (ValkeyRdmaSentinel.HostPort rep : rEps) {
                if (rep.equals(mEp)) {
                    continue;
                }
                NodePool reused = existing.remove(rep);
                if (reused == null) {
                    reused = new NodePool(rep, createNodePool(rep), new AtomicLong(0L));
                }
                nextReplicas.add(reused);
            }
            for (NodePool obsolete : existing.values()) {
                toClose.add(obsolete.pool());
            }
            this.masterNode = nextMaster;
            this.replicaNodes = List.copyOf(nextReplicas);
            this.appliedGeneration = gen;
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
            throw new RdmaException("ValkeyRdmaSentinelPool is closed");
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
            if (masterNode != null) {
                toClose.add(masterNode.pool());
                masterNode = null;
            }
            for (NodePool rp : replicaNodes) {
                toClose.add(rp.pool());
            }
            replicaNodes = List.of();
        }
        watcher.close();
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

}
