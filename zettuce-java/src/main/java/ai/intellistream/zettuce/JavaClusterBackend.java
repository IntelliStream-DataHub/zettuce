package ai.intellistream.zettuce;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure-Java Valkey Cluster engine for macOS, Windows, and older-glibc Linux hosts where the bundled native C11 shared
 * library is unavailable (CLU-4).
 * <p>
 * Mirrors {@code valkey_rdma_cluster.c} semantics: CRC16 slot routing, {@code CLUSTER SLOTS} master+replica discovery,
 * {@link ReadFrom} routing with automatic {@code READONLY}, {@code MOVED}/{@code ASK}/{@code TRYAGAIN}/{@code CLUSTERDOWN}
 * redirects, per-node connection pools ({@code connectionsPerNode}), shard-grouped pipelining, and optional background
 * topology refresh.
 */
final class JavaClusterBackend implements AutoCloseable {

    private static final int CLUSTER_SLOTS = 16384;

    private static final int MAX_REDIRECTS = 6;

    private static final Set<String> REPLICA_ROUTABLE_CMDS = Set.of(
            "PING", "ECHO", "GET", "MGET", "STRLEN", "EXISTS", "TTL", "PTTL",
            "TYPE", "HGET", "HMGET", "HGETALL", "HEXISTS", "HLEN", "HKEYS", "HVALS",
            "LLEN", "LRANGE", "LINDEX", "SCARD", "SMEMBERS", "SISMEMBER",
            "ZCARD", "ZSCORE", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZRANK",
            "ZREVRANK", "ZCOUNT", "GETRANGE", "BITCOUNT", "GETBIT", "BITPOS",
            "PFCOUNT", "GEOPOS", "GEODIST", "GEOSEARCH", "XRANGE", "XREVRANGE",
            "XLEN", "DBSIZE", "FCALL_RO", "EVAL_RO", "EVALSHA_RO");

    private static final Set<String> SCAN_CMDS = Set.of("SCAN", "HSCAN", "SSCAN", "ZSCAN");

    private static final Set<String> TX_CTL_CMDS = Set.of("MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH");

    private static final class NodeEntry {

        final ValkeyRdmaSentinel.HostPort endpoint;

        final ValkeyRdmaPool pool;

        final AtomicLong ewmaNanos = new AtomicLong(0L);

        volatile boolean isReplica;

        NodeEntry(ValkeyRdmaSentinel.HostPort endpoint, ValkeyRdmaPool pool, boolean isReplica) {
            this.endpoint = endpoint;
            this.pool = pool;
            this.isReplica = isReplica;
        }

    }

    private record TopologySnapshot(
            Map<ValkeyRdmaSentinel.HostPort, NodeEntry> nodes,
            NodeEntry[] slotMaster,
            NodeEntry[][] slotReplicas) {
    }

    private final List<ValkeyRdmaSentinel.HostPort> seeds;

    private final RdmaConnectionOptions options;

    private final Object topoLock = new Object();

    private final Object refreshLock = new Object();

    private final AtomicLong topoGen = new AtomicLong(1L);

    private final AtomicInteger connectionsPerNode;

    private volatile ReadFrom readFrom;

    private volatile TopologySnapshot snapshot;

    private final AtomicLong rrCounter = new AtomicLong(0L);

    private final Object bgLock = new Object();

    private ScheduledExecutorService bgExec;

    private ScheduledFuture<?> bgTask;

    private volatile boolean closed;

    JavaClusterBackend(String seedEndpoints, RdmaConnectionOptions options) {
        // Strip CommandListener on internal node pools because ValkeyRdmaClusterClient invokes it once per cluster op.
        this.options = options.getCommandListener() != null ? options.toBuilder().commandListener(null).build() : options;
        this.readFrom = options.getReadFrom() != null ? options.getReadFrom() : ReadFrom.MASTER;
        this.connectionsPerNode = new AtomicInteger(Math.max(1, Math.min(16, options.getConnectionsPerNode())));
        this.seeds = parseSeeds(seedEndpoints);
        if (this.seeds.isEmpty()) {
            throw new RdmaException("No valid cluster seed endpoints: " + seedEndpoints);
        }
        Map<ValkeyRdmaSentinel.HostPort, NodeEntry> initMap = new LinkedHashMap<>();
        ValkeyRdmaSentinel.HostPort firstReachable = null;
        RuntimeException lastErr = null;
        for (ValkeyRdmaSentinel.HostPort ep : seeds) {
            try (ValkeyRdmaConnection probe = ValkeyRdmaClient.create(ep.host(), ep.port(), options).connect()) {
                probe.ping();
                firstReachable = ep;
                break;
            } catch (RuntimeException e) {
                lastErr = e;
            }
        }
        if (firstReachable == null) {
            throw new RdmaException("Zettuce cluster connect failed: no reachable seeds", lastErr);
        }
        NodeEntry firstNode = new NodeEntry(firstReachable, createNodePool(firstReachable), false);
        initMap.put(firstReachable, firstNode);
        NodeEntry[] masters = new NodeEntry[CLUSTER_SLOTS];
        Arrays.fill(masters, firstNode);
        this.snapshot = new TopologySnapshot(Map.copyOf(initMap), masters, new NodeEntry[CLUSTER_SLOTS][]);
        try {
            refreshSlots();
        } catch (RuntimeException ignored) {
            // Standalone fallback stays on firstReachable
        }
        if (options.getTopologyRefreshInterval() != null && !options.getTopologyRefreshInterval().isZero()) {
            setTopologyRefreshInterval(options.getTopologyRefreshInterval());
        }
    }

    private static List<ValkeyRdmaSentinel.HostPort> parseSeeds(String seedEndpoints) {
        List<ValkeyRdmaSentinel.HostPort> out = new ArrayList<>();
        for (String tok : seedEndpoints.split(",")) {
            String t = tok.trim();
            int colon = t.lastIndexOf(':');
            if (colon <= 0 || colon == t.length() - 1) {
                continue;
            }
            String host = t.substring(0, colon).trim();
            int port;
            try {
                port = Integer.parseInt(t.substring(colon + 1).trim());
            } catch (NumberFormatException ignored) {
                continue;
            }
            if (!host.isEmpty() && port > 0 && port <= 65535) {
                out.add(new ValkeyRdmaSentinel.HostPort(host, port));
            }
        }
        return out;
    }

    private ValkeyRdmaPool createNodePool(ValkeyRdmaSentinel.HostPort ep) {
        int maxConns = connectionsPerNode.get();
        return new ValkeyRdmaPool(ValkeyRdmaClient.create(ep.host(), ep.port(), options),
                maxConns, maxConns, Duration.ofSeconds(5), Duration.ofSeconds(60));
    }

    int nodeCount() {
        ensureOpen();
        return snapshot.nodes().size();
    }

    ReadFrom getReadFrom() {
        return readFrom;
    }

    void setReadFrom(ReadFrom rf) {
        Preconditions.notNull(rf, "readFrom must not be null");
        this.readFrom = rf;
    }

    int getConnectionsPerNode() {
        return connectionsPerNode.get();
    }

    void setConnectionsPerNode(int count) {
        Preconditions.isTrue(count >= 1 && count <= 16, "connectionsPerNode must be between 1 and 16");
        int prev = connectionsPerNode.getAndSet(count);
        if (prev != count) {
            // Immediately rebuild per-node pools with the new capacity.
            List<ValkeyRdmaPool> toClose = new ArrayList<>();
            synchronized (topoLock) {
                if (closed) {
                    return;
                }
                TopologySnapshot cur = this.snapshot;
                Map<ValkeyRdmaSentinel.HostPort, NodeEntry> rebuilt = new LinkedHashMap<>();
                for (NodeEntry old : cur.nodes().values()) {
                    rebuilt.put(old.endpoint, new NodeEntry(old.endpoint, createNodePool(old.endpoint), old.isReplica));
                    toClose.add(old.pool);
                }
                NodeEntry[] masters = new NodeEntry[CLUSTER_SLOTS];
                NodeEntry[][] reps = new NodeEntry[CLUSTER_SLOTS][];
                for (int s = 0; s < CLUSTER_SLOTS; s++) {
                    masters[s] = cur.slotMaster()[s] != null ? rebuilt.get(cur.slotMaster()[s].endpoint) : null;
                    if (cur.slotReplicas()[s] != null) {
                        NodeEntry[] r = new NodeEntry[cur.slotReplicas()[s].length];
                        for (int i = 0; i < r.length; i++) {
                            r[i] = rebuilt.get(cur.slotReplicas()[s][i].endpoint);
                        }
                        reps[s] = r;
                    }
                }
                this.snapshot = new TopologySnapshot(Map.copyOf(rebuilt), masters, reps);
            }
            for (ValkeyRdmaPool p : toClose) {
                try {
                    p.close();
                } catch (RuntimeException ignored) {
                }
            }
        }
    }

    void setTopologyRefreshInterval(Duration interval) {
        Preconditions.notNull(interval, "topologyRefreshInterval must not be null");
        Preconditions.isTrue(!interval.isNegative(), "topologyRefreshInterval must not be negative");
        synchronized (bgLock) {
            if (bgTask != null) {
                bgTask.cancel(false);
                bgTask = null;
            }
            if (interval.isZero() || closed) {
                return;
            }
            long ms = Math.max(50L, interval.toMillis());
            if (bgExec == null) {
                bgExec = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "zettuce-java-cluster-topo");
                    t.setDaemon(true);
                    return t;
                });
            }
            bgTask = bgExec.scheduleWithFixedDelay(() -> {
                if (!closed) {
                    try {
                        refreshSlots();
                    } catch (RuntimeException ignored) {
                    }
                }
            }, ms, ms, TimeUnit.MILLISECONDS);
        }
    }

    void refreshSlots() {
        refreshSlots(0L);
    }

    void refreshSlots(long expectedGen) {
        ensureOpen();
        synchronized (refreshLock) {
            if (expectedGen != 0L && topoGen.get() != expectedGen) {
                return;
            }
            List<ValkeyRdmaSentinel.HostPort> candidates = new ArrayList<>();
            TopologySnapshot cur = this.snapshot;
            if (cur != null) {
                for (NodeEntry n : cur.nodes().values()) {
                    candidates.add(n.endpoint);
                }
            }
            for (ValkeyRdmaSentinel.HostPort s : seeds) {
                if (!candidates.contains(s)) {
                    candidates.add(s);
                }
            }

            RuntimeException lastErr = null;
            for (ValkeyRdmaSentinel.HostPort ep : candidates) {
                try {
                    Object reply;
                    NodeEntry existing = cur != null ? cur.nodes().get(ep) : null;
                    if (existing != null) {
                        try (ValkeyRdmaConnection c = existing.pool.borrow()) {
                            reply = c.execute("CLUSTER", "SLOTS");
                        }
                    } else {
                        try (ValkeyRdmaConnection c = ValkeyRdmaClient.create(ep.host(), ep.port(), options).connect()) {
                            reply = c.execute("CLUSTER", "SLOTS");
                        }
                    }
                    if (reply instanceof List<?> ranges && !ranges.isEmpty()) {
                        applyClusterSlots(ep, ranges);
                        return;
                    }
                } catch (ValkeyCommandException e) {
                    String msg = e.getMessage() != null ? e.getMessage() : "";
                    if (msg.contains("cluster support disabled") || msg.contains("unknown command")
                            || msg.contains("unknown subcommand")) {
                        applyStandalone(ep);
                        return;
                    }
                    lastErr = e;
                } catch (RuntimeException e) {
                    lastErr = e;
                }
            }
            throw new RdmaException("CLUSTER SLOTS refresh failed", lastErr);
        }
    }

    private void applyStandalone(ValkeyRdmaSentinel.HostPort ep) {
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (closed) {
                return;
            }
            Map<ValkeyRdmaSentinel.HostPort, NodeEntry> prev = new LinkedHashMap<>(snapshot.nodes());
            NodeEntry target = prev.remove(ep);
            if (target == null) {
                target = new NodeEntry(ep, createNodePool(ep), false);
            } else {
                target.isReplica = false;
            }
            for (NodeEntry obs : prev.values()) {
                toClose.add(obs.pool);
            }
            NodeEntry[] masters = new NodeEntry[CLUSTER_SLOTS];
            Arrays.fill(masters, target);
            this.snapshot = new TopologySnapshot(Map.of(ep, target), masters, new NodeEntry[CLUSTER_SLOTS][]);
            topoGen.incrementAndGet();
        }
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private void applyClusterSlots(ValkeyRdmaSentinel.HostPort answering, List<?> ranges) {
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (closed) {
                return;
            }
            Map<ValkeyRdmaSentinel.HostPort, NodeEntry> prev = new LinkedHashMap<>(snapshot.nodes());
            Map<ValkeyRdmaSentinel.HostPort, NodeEntry> next = new LinkedHashMap<>();
            NodeEntry[] masters = new NodeEntry[CLUSTER_SLOTS];
            NodeEntry[][] reps = new NodeEntry[CLUSTER_SLOTS][];

            for (Object item : ranges) {
                if (!(item instanceof List<?> entry) || entry.size() < 3) {
                    continue;
                }
                int start = toInt(entry.get(0));
                int end = toInt(entry.get(1));
                if (start < 0 || end >= CLUSTER_SLOTS || start > end) {
                    continue;
                }
                ValkeyRdmaSentinel.HostPort mEp = parseEndpoint(entry.get(2), answering.host());
                if (mEp == null) {
                    continue;
                }
                NodeEntry mNode = next.get(mEp);
                if (mNode == null) {
                    mNode = prev.remove(mEp);
                    if (mNode == null) {
                        mNode = new NodeEntry(mEp, createNodePool(mEp), false);
                    }
                    mNode.isReplica = false;
                    next.put(mEp, mNode);
                } else {
                    mNode.isReplica = false;
                }

                List<NodeEntry> rangeReps = new ArrayList<>();
                for (int i = 3; i < entry.size(); i++) {
                    ValkeyRdmaSentinel.HostPort rEp = parseEndpoint(entry.get(i), answering.host());
                    if (rEp == null || rEp.equals(mEp)) {
                        continue;
                    }
                    NodeEntry rNode = next.get(rEp);
                    if (rNode == null) {
                        rNode = prev.remove(rEp);
                        if (rNode == null) {
                            rNode = new NodeEntry(rEp, createNodePool(rEp), true);
                        } else {
                            // Demoted masters or replica seeds reused from prev must be marked replica!
                            rNode.isReplica = true;
                        }
                        next.put(rEp, rNode);
                    }
                    rangeReps.add(rNode);
                }
                NodeEntry[] repArr = rangeReps.isEmpty() ? null : rangeReps.toArray(new NodeEntry[0]);
                for (int s = start; s <= end; s++) {
                    masters[s] = mNode;
                    reps[s] = repArr;
                }
            }
            if (next.isEmpty()) {
                return;
            }
            NodeEntry fallbackMaster = next.values().iterator().next();
            for (int s = 0; s < CLUSTER_SLOTS; s++) {
                if (masters[s] == null) {
                    masters[s] = fallbackMaster;
                }
            }
            for (NodeEntry obs : prev.values()) {
                toClose.add(obs.pool);
            }
            this.snapshot = new TopologySnapshot(Map.copyOf(next), masters, reps);
            topoGen.incrementAndGet();
        }
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private ValkeyRdmaSentinel.HostPort parseEndpoint(Object obj, String fallbackHost) {
        if (!(obj instanceof List<?> list) || list.size() < 2) {
            return null;
        }
        String host = list.get(0) != null ? list.get(0).toString() : "";
        if (host.isEmpty()) {
            host = fallbackHost;
        }
        int rawPort = toInt(list.get(1));
        if (rawPort <= 0 || rawPort > 65535) {
            return null;
        }
        int portOff = options.getTlsOptions() != null && options.getTlsOptions().isEnabled()
                ? 0 : options.getRdmaPortOffset();
        int mapped = rawPort + portOff;
        int port = (mapped > 0 && mapped <= 65535) ? mapped : rawPort;
        return new ValkeyRdmaSentinel.HostPort(host, port);
    }

    private static int toInt(Object obj) {
        if (obj instanceof Number n) {
            return n.intValue();
        }
        if (obj != null) {
            try {
                return Integer.parseInt(obj.toString());
            } catch (NumberFormatException ignored) {
            }
        }
        return -1;
    }

    private NodeEntry getOrAddNode(ValkeyRdmaSentinel.HostPort ep, int movedSlot) {
        synchronized (topoLock) {
            ensureOpen();
            TopologySnapshot cur = this.snapshot;
            NodeEntry target = cur.nodes().get(ep);
            boolean needRebuild = (target == null);
            Map<ValkeyRdmaSentinel.HostPort, NodeEntry> map = needRebuild
                    ? new LinkedHashMap<>(cur.nodes()) : cur.nodes();
            if (target == null) {
                target = new NodeEntry(ep, createNodePool(ep), false);
                map.put(ep, target);
            }
            NodeEntry[] masters = cur.slotMaster();
            if (movedSlot >= 0 && movedSlot < CLUSTER_SLOTS && masters[movedSlot] != target) {
                masters = masters.clone();
                masters[movedSlot] = target;
                needRebuild = true;
            }
            if (needRebuild) {
                this.snapshot = new TopologySnapshot(Map.copyOf(map), masters, cur.slotReplicas());
            }
            return target;
        }
    }

    private static boolean isReplicaRoutable(String[] args) {
        return args.length > 0 && REPLICA_ROUTABLE_CMDS.contains(args[0].toUpperCase(Locale.ROOT));
    }

    private boolean canRetryAfterSend(String[] args) {
        RdmaConnectionOptions.RetryPolicy policy = options.getRetryPolicy();
        if (policy == RdmaConnectionOptions.RetryPolicy.NONE) {
            return false;
        }
        if (policy == RdmaConnectionOptions.RetryPolicy.ALWAYS) {
            return true;
        }
        if (args.length == 0) {
            return false;
        }
        String cmd = args[0].toUpperCase(Locale.ROOT);
        return REPLICA_ROUTABLE_CMDS.contains(cmd) || SCAN_CMDS.contains(cmd);
    }

    private NodeEntry selectNodeForSlot(int slot, boolean readCmd, boolean forceMaster, boolean preferReplicaOverride) {
        TopologySnapshot snap = this.snapshot;
        NodeEntry master = snap.slotMaster()[slot];
        NodeEntry[] reps = snap.slotReplicas()[slot];
        ReadFrom rf = this.readFrom;
        if (preferReplicaOverride && readCmd && reps != null && reps.length > 0) {
            return reps[(int) Math.floorMod(rrCounter.getAndIncrement(), reps.length)];
        }
        if (!readCmd || forceMaster || rf == ReadFrom.MASTER || rf == ReadFrom.MASTER_PREFERRED) {
            return master;
        }
        if (rf == ReadFrom.REPLICA) {
            if (reps == null || reps.length == 0) {
                throw new RdmaException("No replica available for slot " + slot + " under ReadFrom.REPLICA");
            }
            return reps[(int) Math.floorMod(rrCounter.getAndIncrement(), reps.length)];
        }
        if (rf == ReadFrom.REPLICA_PREFERRED) {
            if (reps == null || reps.length == 0) {
                return master;
            }
            return reps[(int) Math.floorMod(rrCounter.getAndIncrement(), reps.length)];
        }
        if (rf == ReadFrom.ANY) {
            int total = 1 + (reps != null ? reps.length : 0);
            int pick = (int) Math.floorMod(rrCounter.getAndIncrement(), total);
            return pick == 0 ? master : reps[pick - 1];
        }
        // LOWEST_LATENCY
        if (reps == null || reps.length == 0) {
            return master;
        }
        int total = 1 + reps.length;
        long tick = rrCounter.getAndIncrement();
        if ((tick & 15L) == 0L) {
            int probe = (int) Math.floorMod(tick >>> 4, total);
            return probe == 0 ? master : reps[probe - 1];
        }
        NodeEntry best = master;
        long bestRtt = master.ewmaNanos.get();
        if (bestRtt > 0L) {
            for (NodeEntry r : reps) {
                long rtt = r.ewmaNanos.get();
                if (rtt == 0L) {
                    return r;
                }
                if (rtt < bestRtt) {
                    bestRtt = rtt;
                    best = r;
                }
            }
        }
        return best;
    }

    private static void recordRtt(NodeEntry node, long nanos) {
        long clamped = Math.max(1L, nanos);
        long prev = node.ewmaNanos.get();
        long next = (prev == 0L || prev >= 10_000_000_000L) ? clamped : ((prev * 7L + clamped) / 8L);
        node.ewmaNanos.set(next);
    }

    Object execute(String routingKey, String[] args) {
        if (args.length > 0 && TX_CTL_CMDS.contains(args[0].toUpperCase(Locale.ROOT))) {
            throw new IllegalArgumentException(
                    "Transaction commands (MULTI/EXEC/DISCARD/WATCH/UNWATCH) require a dedicated connection in pure-Java cluster fallback mode");
        }
        return executeWithHint(routingKey, args, 0, null, -1, 0L);
    }

    private Object executeWithHint(String routingKey, String[] args, int initRedirKind,
            ValkeyRdmaSentinel.HostPort initTarget, int initSlot, long batchSeenGen) {
        ensureOpen();
        int slot = routingKey != null && !routingKey.isEmpty()
                ? ValkeyRdmaClusterClient.keySlotJava(routingKey.getBytes(StandardCharsets.UTF_8))
                : 0;
        boolean readCmd = isReplicaRoutable(args);
        boolean forceMaster = false;
        boolean preferReplicaOverride = false;
        boolean sendAsking = (initRedirKind == 2);
        boolean isAskTarget = (initRedirKind == 2);
        long seenGen = batchSeenGen != 0L ? batchSeenGen : topoGen.get();
        NodeEntry node = null;
        if (initRedirKind == 1 && initTarget != null) {
            try {
                refreshSlots(seenGen);
            } catch (RuntimeException ignored) {
            }
            seenGen = topoGen.get();
            node = getOrAddNode(initTarget, initSlot >= 0 ? initSlot : slot);
        } else if (initRedirKind == 2 && initTarget != null) {
            node = getOrAddNode(initTarget, -1);
        }

        RuntimeException lastErr = null;
        for (int attempt = 0; attempt <= MAX_REDIRECTS; attempt++) {
            if (node == null) {
                seenGen = topoGen.get();
                node = selectNodeForSlot(slot, readCmd, forceMaster, preferReplicaOverride);
            }
            boolean isRep = node.isReplica;
            // Phase A (pre-send): borrow + optional READONLY + optional ASKING (nothing sent yet for user command).
            ValkeyRdmaConnection borrowed;
            try {
                borrowed = node.pool.borrow();
                try {
                    if (isRep && readCmd) {
                        borrowed.execute("READONLY");
                    }
                    if (sendAsking) {
                        borrowed.execute("ASKING");
                        sendAsking = false;
                    }
                } catch (RuntimeException prepErr) {
                    borrowed.close();
                    throw prepErr;
                }
            } catch (RdmaException preErr) {
                node.ewmaNanos.set(10_000_000_000L);
                lastErr = preErr;
                isAskTarget = false;
                sendAsking = false;
                if (isRep && readFrom != ReadFrom.REPLICA) {
                    try {
                        refreshSlots(seenGen);
                    } catch (RuntimeException ignored) {
                    }
                    forceMaster = true;
                    preferReplicaOverride = false;
                    node = null;
                    continue;
                }
                if (!isRep && readCmd && !preferReplicaOverride
                        && (readFrom == ReadFrom.MASTER_PREFERRED || readFrom == ReadFrom.ANY
                                || readFrom == ReadFrom.LOWEST_LATENCY)) {
                    preferReplicaOverride = true;
                    node = null;
                    continue;
                }
                try {
                    refreshSlots(seenGen);
                } catch (RuntimeException ignored) {
                }
                node = null;
                continue;
            }

            // Phase B (post-send): execute user command; transport errors obey RetryPolicy!
            try (ValkeyRdmaConnection conn = borrowed) {
                long t0 = readFrom == ReadFrom.LOWEST_LATENCY ? System.nanoTime() : 0L;
                Object res = conn.execute(args);
                if (readFrom == ReadFrom.LOWEST_LATENCY) {
                    recordRtt(node, System.nanoTime() - t0);
                }
                return res;
            } catch (ValkeyCommandException e) {
                String msg = e.getMessage() != null ? e.getMessage() : "";
                if (msg.startsWith("MOVED ")) {
                    int mSlot = parseRedirectSlot(msg, slot);
                    ValkeyRdmaSentinel.HostPort hp = parseRedirectTarget(msg, node.endpoint.host());
                    if (hp != null) {
                        try {
                            refreshSlots(seenGen);
                        } catch (RuntimeException ignored) {
                        }
                        seenGen = topoGen.get();
                        node = getOrAddNode(hp, mSlot);
                        sendAsking = false;
                        isAskTarget = false;
                        continue;
                    }
                } else if (msg.startsWith("ASK ")) {
                    ValkeyRdmaSentinel.HostPort hp = parseRedirectTarget(msg, node.endpoint.host());
                    if (hp != null) {
                        node = getOrAddNode(hp, -1);
                        sendAsking = true;
                        isAskTarget = true;
                        continue;
                    }
                } else if (msg.startsWith("TRYAGAIN") || msg.startsWith("CLUSTERDOWN")) {
                    sleepQuiet(15L << Math.min(attempt, 4));
                    if (msg.startsWith("CLUSTERDOWN")) {
                        try {
                            refreshSlots(seenGen);
                        } catch (RuntimeException ignored) {
                        }
                        isAskTarget = false;
                        sendAsking = false;
                        node = null;
                    } else if (isAskTarget) {
                        // Restore ASKING when an ASK target answers TRYAGAIN.
                        sendAsking = true;
                    }
                    continue;
                } else if (isRep && (msg.startsWith("LOADING") || msg.startsWith("MASTERDOWN"))) {
                    node.ewmaNanos.set(10_000_000_000L);
                    if (readFrom != ReadFrom.REPLICA) {
                        forceMaster = true;
                        preferReplicaOverride = false;
                    }
                    node = null;
                    continue;
                }
                throw e;
            } catch (RdmaException postErr) {
                node.ewmaNanos.set(10_000_000_000L);
                if (!canRetryAfterSend(args)) {
                    throw postErr;
                }
                lastErr = postErr;
                isAskTarget = false;
                sendAsking = false;
                if (isRep && readFrom != ReadFrom.REPLICA) {
                    try {
                        refreshSlots(seenGen);
                    } catch (RuntimeException ignored) {
                    }
                    forceMaster = true;
                    preferReplicaOverride = false;
                    node = null;
                    continue;
                }
                if (!isRep && readCmd && !preferReplicaOverride
                        && (readFrom == ReadFrom.MASTER_PREFERRED || readFrom == ReadFrom.ANY
                                || readFrom == ReadFrom.LOWEST_LATENCY)) {
                    preferReplicaOverride = true;
                    node = null;
                    continue;
                }
                try {
                    refreshSlots(seenGen);
                } catch (RuntimeException ignored) {
                }
                node = null;
            }
        }
        throw lastErr != null ? lastErr : new RdmaException("Cluster exceeded max redirects");
    }

    List<Object> executeBatch(List<ValkeyRdmaClusterBatch.QueuedCommand> commands) {
        ensureOpen();
        int n = commands.size();
        for (ValkeyRdmaClusterBatch.QueuedCommand q : commands) {
            if (q.args().length > 0 && TX_CTL_CMDS.contains(q.args()[0].toUpperCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "Transaction commands (MULTI/EXEC/DISCARD/WATCH/UNWATCH) are not supported in cluster batches");
            }
        }
        long batchSeenGen = topoGen.get();
        Object[] results = new Object[n];
        NodeEntry[] itemNodes = new NodeEntry[n];
        Map<NodeEntry, List<Integer>> groups = new LinkedHashMap<>();
        boolean[] retry = new boolean[n];
        int[] redirKind = new int[n];
        int[] redirSlot = new int[n];
        ValkeyRdmaSentinel.HostPort[] redirTarget = new ValkeyRdmaSentinel.HostPort[n];

        for (int i = 0; i < n; i++) {
            ValkeyRdmaClusterBatch.QueuedCommand q = commands.get(i);
            int slot = q.routingKey() != null && !q.routingKey().isEmpty()
                    ? ValkeyRdmaClusterClient.keySlotJava(q.routingKey().getBytes(StandardCharsets.UTF_8))
                    : 0;
            try {
                NodeEntry nd = selectNodeForSlot(slot, isReplicaRoutable(q.args()), false, false);
                itemNodes[i] = nd;
                groups.computeIfAbsent(nd, k -> new ArrayList<>()).add(i);
            } catch (RuntimeException e) {
                retry[i] = true;
            }
        }

        for (Map.Entry<NodeEntry, List<Integer>> ge : groups.entrySet()) {
            NodeEntry nd = ge.getKey();
            List<Integer> idxs = ge.getValue();
            ValkeyRdmaConnection borrowed;
            try {
                borrowed = nd.pool.borrow();
                if (nd.isReplica) {
                    try {
                        borrowed.execute("READONLY");
                    } catch (RuntimeException prepErr) {
                        borrowed.close();
                        throw prepErr;
                    }
                }
            } catch (RdmaException preErr) {
                nd.ewmaNanos.set(10_000_000_000L);
                // Pre-send failure: nothing transmitted to this shard, safe to retry all items.
                for (int orig : idxs) {
                    retry[orig] = true;
                }
                continue;
            }

            try (ValkeyRdmaConnection conn = borrowed) {
                ValkeyRdmaBatch batch = conn.batch();
                for (int orig : idxs) {
                    batch.command(commands.get(orig).args());
                }
                List<Object> reps = batch.execute();
                for (int k = 0; k < idxs.size(); k++) {
                    int orig = idxs.get(k);
                    Object r = reps.get(k);
                    if (r instanceof ValkeyCommandException vce) {
                        String msg = vce.getMessage() != null ? vce.getMessage() : "";
                        if (msg.startsWith("MOVED ")) {
                            retry[orig] = true;
                            redirKind[orig] = 1;
                            redirSlot[orig] = parseRedirectSlot(msg, -1);
                            redirTarget[orig] = parseRedirectTarget(msg, nd.endpoint.host());
                        } else if (msg.startsWith("ASK ")) {
                            retry[orig] = true;
                            redirKind[orig] = 2;
                            redirTarget[orig] = parseRedirectTarget(msg, nd.endpoint.host());
                        } else if (msg.startsWith("TRYAGAIN") || msg.startsWith("CLUSTERDOWN")
                                || (nd.isReplica && (msg.startsWith("LOADING") || msg.startsWith("MASTERDOWN")))) {
                            retry[orig] = true;
                        } else {
                            results[orig] = r;
                        }
                    } else {
                        results[orig] = r;
                    }
                }
            } catch (RdmaException postErr) {
                nd.ewmaNanos.set(10_000_000_000L);
                // Post-send failure: only retry commands permitted by RetryPolicy!
                for (int orig : idxs) {
                    if (canRetryAfterSend(commands.get(orig).args())) {
                        retry[orig] = true;
                    } else {
                        results[orig] = postErr;
                    }
                }
            }
        }

        Map<NodeEntry, RdmaException> deadNodeErr = new HashMap<>();
        Map<NodeEntry, Long> deadNodeGen = new HashMap<>();
        for (int i = 0; i < n; i++) {
            if (!retry[i]) {
                continue;
            }
            NodeEntry origNode = itemNodes[i];
            if (redirKind[i] == 0 && origNode != null) {
                RdmaException cached = deadNodeErr.get(origNode);
                Long cachedGen = deadNodeGen.get(origNode);
                if (cached != null && cachedGen != null && cachedGen == topoGen.get()) {
                    results[i] = cached;
                    continue;
                }
            }
            ValkeyRdmaClusterBatch.QueuedCommand q = commands.get(i);
            try {
                results[i] = executeWithHint(q.routingKey(), q.args(), redirKind[i], redirTarget[i],
                        redirSlot[i], batchSeenGen);
            } catch (RdmaException err) {
                // Covers both ValkeyCommandException and transport RdmaException without discarding sibling results.
                results[i] = err;
                if (!(err instanceof ValkeyCommandException) && redirKind[i] == 0 && origNode != null) {
                    deadNodeErr.put(origNode, err);
                    deadNodeGen.put(origNode, topoGen.get());
                }
            }
        }
        return Arrays.asList(results);
    }

    private static int parseRedirectSlot(String msg, int fallback) {
        String[] parts = msg.split("\\s+");
        if (parts.length < 3) {
            return fallback;
        }
        try {
            int s = Integer.parseInt(parts[1]);
            return (s >= 0 && s < CLUSTER_SLOTS) ? s : fallback;
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private ValkeyRdmaSentinel.HostPort parseRedirectTarget(String msg, String fallbackHost) {
        String[] parts = msg.split("\\s+");
        if (parts.length < 3) {
            return null;
        }
        String hp = parts[2];
        int colon = hp.lastIndexOf(':');
        if (colon < 0 || colon == hp.length() - 1) {
            return null;
        }
        String host = hp.substring(0, colon);
        if (host.isEmpty()) {
            host = fallbackHost;
        }
        try {
            int rawPort = Integer.parseInt(hp.substring(colon + 1));
            if (rawPort > 0 && rawPort <= 65535) {
                int portOff = options.getTlsOptions() != null && options.getTlsOptions().isEnabled()
                        ? 0 : options.getRdmaPortOffset();
                int mapped = rawPort + portOff;
                int port = (mapped > 0 && mapped <= 65535) ? mapped : rawPort;
                return new ValkeyRdmaSentinel.HostPort(host, port);
            }
        } catch (NumberFormatException ignored) {
        }
        return null;
    }

    private static void sleepQuiet(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new RdmaException("ValkeyRdmaClusterClient is closed");
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        synchronized (bgLock) {
            if (bgTask != null) {
                bgTask.cancel(false);
                bgTask = null;
            }
            if (bgExec != null) {
                bgExec.shutdownNow();
                bgExec = null;
            }
        }
        List<ValkeyRdmaPool> toClose = new ArrayList<>();
        synchronized (topoLock) {
            if (snapshot != null) {
                for (NodeEntry n : snapshot.nodes().values()) {
                    toClose.add(n.pool);
                }
            }
        }
        for (ValkeyRdmaPool p : toClose) {
            try {
                p.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

}
