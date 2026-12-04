/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaClusterClient.java
 *      C-engine-backed Valkey Cluster client over RDMA via Java 25 FFM.
 *
 * BIG PICTURE
 * -----------
 * Wraps the native C cluster engine (valkey_rdma_cluster.c), which owns the
 * 16384-slot routing table, per-master RDMA connections, CRC16-CCITT hash-tag
 * computation, and automatic MOVED/ASK redirect handling in C.
 *
 * THREAD SAFETY (CL-1 / D1)
 * -------------------------
 * Each command allocates its own confined scratch Arena for request arguments
 * and the 32-byte `valkey_rdma_reply_t` descriptor. The C cluster engine deep-
 * copies the entire reply tree (or per-call error message) into a single
 * caller-owned heap block before releasing its mutex, and this client always
 * releases that block via `RdmaEngineNative.replyFree()` in a `finally` block.
 * As a result, a single `ValkeyRdmaClusterClient` instance may be safely shared
 * across concurrent platform or virtual threads, including concurrent `close()`
 * while calls are in flight (LC-1: in-flight calls are interrupted and native
 * handles are freed only after the last active call exits). Note that session-
 * mutating commands such as `MULTI` or `WATCH` require a dedicated connection.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;


/**
 * Thread-safe Valkey Cluster RDMA client powered by C-side CRC16 slot routing and automatic {@code MOVED}/{@code ASK}
 * redirects.
 *
 * @since 8.0
 */
public final class ValkeyRdmaClusterClient implements AutoCloseable {

    private final Object lifecycleLock = new Object();

    private final JavaClusterBackend javaBackend;

    private final RdmaConnectionOptions options;

    private final String seedHost;

    private final int seedPort;

    private MemorySegment clusterHandle;

    private Arena upcallArena;

    private int inFlight;

    private boolean closing;

    private boolean destroyed;

    private ValkeyRdmaClusterClient(String seedEndpoints, RdmaConnectionOptions options) {
        Preconditions.notEmpty(seedEndpoints, "Seed endpoints must not be empty");
        Preconditions.notNull(options, "Options must not be null");
        this.options = options;
        String firstSeed = seedEndpoints.split(",")[0].trim();
        int colon = firstSeed.lastIndexOf(':');
        this.seedHost = colon > 0 ? firstSeed.substring(0, colon) : firstSeed;
        int parsedPort = 6379;
        if (colon > 0 && colon + 1 < firstSeed.length()) {
            try {
                parsedPort = Integer.parseInt(firstSeed.substring(colon + 1).trim());
            } catch (NumberFormatException ignored) {
            }
        }
        this.seedPort = parsedPort;
        boolean forceJava = Boolean.getBoolean("zettuce.force.java.fallback");
        if (forceJava || !RdmaNative.isNativeAvailable()) {
            this.javaBackend = new JavaClusterBackend(seedEndpoints, options);
            this.clusterHandle = null;
            this.upcallArena = null;
            return;
        }
        this.javaBackend = null;
        Arena arena = options.getCredentialsProvider() != null ? Arena.ofShared() : null;
        try {
            this.clusterHandle = RdmaEngineNative.clusterConnectSeeds(seedEndpoints, options, arena);
            this.upcallArena = arena;
        } catch (Throwable t) {
            if (arena != null) {
                arena.close();
            }
            throw t;
        }
    }

    public static ValkeyRdmaClusterClient connect(String seedHost, int seedPort) {
        return new ValkeyRdmaClusterClient(seedHost + ":" + seedPort, RdmaConnectionOptions.defaults());
    }

    public static ValkeyRdmaClusterClient connect(String seedHost, int seedPort, RdmaConnectionOptions options) {
        return new ValkeyRdmaClusterClient(seedHost + ":" + seedPort, options);
    }

    public static ValkeyRdmaClusterClient connectSeeds(String seedEndpoints, RdmaConnectionOptions options) {
        return new ValkeyRdmaClusterClient(seedEndpoints, options);
    }

    /**
     * Compute the Valkey Cluster hash slot (0..16383) via C CRC16-CCITT (or pure-Java fallback when native library is
     * unavailable), respecting {@code {hash-tag}}.
     */
    public static int keySlot(String key) {
        Preconditions.notNull(key, "Key must not be null");
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        if (!RdmaNative.isNativeAvailable()) {
            return keySlotJava(bytes);
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(Math.max(1, bytes.length));
            if (bytes.length > 0) {
                MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
            }
            return RdmaEngineNative.keySlot(seg, bytes.length);
        }
    }

    static int keySlotJava(byte[] key) {
        int start = 0;
        int end = key.length;
        for (int i = 0; i < key.length; i++) {
            if (key[i] == '{') {
                for (int j = i + 1; j < key.length; j++) {
                    if (key[j] == '}') {
                        if (j > i + 1) {
                            start = i + 1;
                            end = j;
                        }
                        break;
                    }
                }
                break;
            }
        }
        int crc = 0;
        for (int i = start; i < end; i++) {
            crc ^= (key[i] & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                if ((crc & 0x8000) != 0) {
                    crc = ((crc << 1) ^ 0x1021) & 0xFFFF;
                } else {
                    crc = (crc << 1) & 0xFFFF;
                }
            }
        }
        return crc & 0x3FFF;
    }

    public int nodeCount() {
        if (javaBackend != null) {
            return javaBackend.nodeCount();
        }
        MemorySegment h = beginCall();
        try {
            return RdmaEngineNative.clusterNodeCount(h);
        } finally {
            endCall();
        }
    }

    public void refreshSlots() {
        if (javaBackend != null) {
            javaBackend.refreshSlots();
            return;
        }
        MemorySegment h = beginCall();
        try {
            int rc = RdmaEngineNative.clusterRefreshSlots(h);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("CLUSTER SLOTS refresh failed: " + RdmaEngineNative.clusterLastError(h));
            }
        } finally {
            endCall();
        }
    }

    public void setReadFrom(ReadFrom readFrom) {
        Preconditions.notNull(readFrom, "readFrom must not be null");
        if (javaBackend != null) {
            javaBackend.setReadFrom(readFrom);
            return;
        }
        MemorySegment h = beginCall();
        try {
            int rc = RdmaEngineNative.clusterSetReadFrom(h, readFrom.code());
            if (rc != RdmaNative.OK) {
                throw new RdmaException("setReadFrom failed: " + RdmaEngineNative.clusterLastError(h));
            }
        } finally {
            endCall();
        }
    }

    public ReadFrom getReadFrom() {
        if (javaBackend != null) {
            return javaBackend.getReadFrom();
        }
        MemorySegment h = beginCall();
        try {
            return ReadFrom.fromCode(RdmaEngineNative.clusterGetReadFrom(h));
        } finally {
            endCall();
        }
    }

    /** Configure per-node connection pool size (1..16) for hot-shard parallelism. */
    public void setConnectionsPerNode(int connectionsPerNode) {
        Preconditions.isTrue(connectionsPerNode >= 1 && connectionsPerNode <= 16,
                "connectionsPerNode must be between 1 and 16");
        if (javaBackend != null) {
            javaBackend.setConnectionsPerNode(connectionsPerNode);
            return;
        }
        MemorySegment h = beginCall();
        try {
            int rc = RdmaEngineNative.clusterSetConnectionsPerNode(h, connectionsPerNode);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("setConnectionsPerNode failed: " + RdmaEngineNative.clusterLastError(h));
            }
        } finally {
            endCall();
        }
    }

    public int getConnectionsPerNode() {
        if (javaBackend != null) {
            return javaBackend.getConnectionsPerNode();
        }
        MemorySegment h = beginCall();
        try {
            return RdmaEngineNative.clusterGetConnectionsPerNode(h);
        } finally {
            endCall();
        }
    }

    /** Enable ({@code > 0}) or disable ({@link Duration#ZERO}) periodic background CLUSTER SLOTS refresh. */
    public void setTopologyRefreshInterval(Duration interval) {
        Preconditions.notNull(interval, "interval must not be null");
        Preconditions.isTrue(!interval.isNegative(), "interval must not be negative");
        if (javaBackend != null) {
            javaBackend.setTopologyRefreshInterval(interval);
            return;
        }
        MemorySegment h = beginCall();
        try {
            int ms = interval.isZero() ? 0 : Math.toIntExact(Math.max(1L, interval.toMillis()));
            int rc = RdmaEngineNative.clusterSetTopologyRefreshMs(h, ms);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("setTopologyRefreshInterval failed: " + RdmaEngineNative.clusterLastError(h));
            }
        } finally {
            endCall();
        }
    }

    /** Create a shard-aware pipelined batch builder for this cluster client. */
    public ValkeyRdmaClusterBatch batch() {
        return new ValkeyRdmaClusterBatch(this);
    }

    /** Scatter-gather MGET across arbitrary keys (any slots/shards) preserving exact input key order. */
    public List<String> mget(List<String> keys) {
        Preconditions.notNull(keys, "Keys must not be null");
        if (keys.isEmpty()) {
            return List.of();
        }
        ValkeyRdmaClusterBatch b = batch();
        for (String k : keys) {
            b.get(k);
        }
        List<Object> reps = b.execute();
        List<String> out = new ArrayList<>(reps.size());
        for (Object r : reps) {
            if (r instanceof RuntimeException re) {
                throw re;
            }
            out.add(r != null ? r.toString() : null);
        }
        return out;
    }

    /** Scatter-gather MSET across arbitrary key-value pairs (any slots/shards). */
    public void mset(Map<String, String> entries) {
        Preconditions.notNull(entries, "Entries must not be null");
        if (entries.isEmpty()) {
            return;
        }
        ValkeyRdmaClusterBatch b = batch();
        for (Map.Entry<String, String> e : entries.entrySet()) {
            b.set(e.getKey(), e.getValue());
        }
        List<Object> reps = b.execute();
        for (Object r : reps) {
            if (r instanceof RuntimeException re) {
                throw re;
            }
        }
    }

    /** Scatter-gather DEL across arbitrary keys (any slots/shards), returning total deleted count. */
    public long del(List<String> keys) {
        Preconditions.notNull(keys, "Keys must not be null");
        if (keys.isEmpty()) {
            return 0L;
        }
        ValkeyRdmaClusterBatch b = batch();
        for (String k : keys) {
            b.del(k);
        }
        List<Object> reps = b.execute();
        long total = 0L;
        for (Object r : reps) {
            if (r instanceof RuntimeException re) {
                throw re;
            }
            if (r instanceof Number num) {
                total += num.longValue();
            }
        }
        return total;
    }

    List<Object> executeBatch(List<ValkeyRdmaClusterBatch.QueuedCommand> commands) {
        if (commands.isEmpty()) {
            return List.of();
        }
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return executeBatchCore(commands);
        }
        CommandListener.CommandContext ctx = clusterListenerCtx("BATCH", true, commands.size());
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        List<Object> res;
        try {
            res = executeBatchCore(commands);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private List<Object> executeBatchCore(List<ValkeyRdmaClusterBatch.QueuedCommand> commands) {
        if (javaBackend != null) {
            return javaBackend.executeBatch(commands);
        }
        MemorySegment h = beginCall();
        try {
            MemorySegment cBatch = RdmaEngineNative.clusterBatchCreate(h);
            if (cBatch.equals(MemorySegment.NULL)) {
                throw new RdmaException("Cluster batch create failed: " + RdmaEngineNative.clusterLastError(h));
            }
            try (Arena a = Arena.ofConfined()) {
                for (ValkeyRdmaClusterBatch.QueuedCommand q : commands) {
                    byte[] rkBytes = q.routingKey() != null ? q.routingKey().getBytes(StandardCharsets.UTF_8) : null;
                    String[] args = q.args();
                    byte[][] argBytes = new byte[args.length][];
                    long totalBytes = rkBytes != null ? rkBytes.length : 0L;
                    for (int i = 0; i < args.length; i++) {
                        argBytes[i] = args[i].getBytes(StandardCharsets.UTF_8);
                        totalBytes += argBytes[i].length;
                    }
                    MemorySegment buf = a.allocate(Math.max(1L, totalBytes));
                    MemorySegment argvPtrs = a.allocate(ValueLayout.ADDRESS, args.length);
                    MemorySegment argvLens = a.allocate(ValueLayout.JAVA_INT, args.length);
                    long off = 0L;
                    MemorySegment rkSeg = MemorySegment.NULL;
                    int rkLen = 0;
                    if (rkBytes != null && rkBytes.length > 0) {
                        MemorySegment.copy(rkBytes, 0, buf, ValueLayout.JAVA_BYTE, 0L, rkBytes.length);
                        rkSeg = buf.asSlice(0L, rkBytes.length);
                        rkLen = rkBytes.length;
                        off = rkBytes.length;
                    }
                    for (int i = 0; i < args.length; i++) {
                        byte[] b = argBytes[i];
                        if (b.length > 0) {
                            MemorySegment.copy(b, 0, buf, ValueLayout.JAVA_BYTE, off, b.length);
                        }
                        argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, b.length > 0 ? buf.asSlice(off, b.length) : buf.asSlice(0L, 0L));
                        argvLens.setAtIndex(ValueLayout.JAVA_INT, i, b.length);
                        off += b.length;
                    }
                    int arc = RdmaEngineNative.clusterBatchAdd(cBatch, rkSeg, rkLen, args.length, argvPtrs, argvLens);
                    if (arc != RdmaNative.OK) {
                        throw new RdmaException("Cluster batch add failed: " + RdmaEngineNative.clusterLastError(h));
                    }
                }
                int n = commands.size();
                MemorySegment outReplies = a.allocate(RdmaEngineNative.REPLY_SIZE * n, 8L);
                int got = RdmaEngineNative.clusterBatchExec(cBatch, outReplies, n);
                if (got < 0) {
                    throw new RdmaException("Cluster batch exec failed: " + RdmaEngineNative.clusterLastError(h));
                }
                try {
                    List<Object> results = new ArrayList<>(got);
                    for (int i = 0; i < got; i++) {
                        long off = (long) i * RdmaEngineNative.REPLY_SIZE;
                        int type = outReplies.get(ValueLayout.JAVA_INT, off + RdmaEngineNative.REPLY_OFF_TYPE);
                        if (type == RdmaEngineNative.REPLY_ERROR) {
                            long errCode = outReplies.get(ValueLayout.JAVA_LONG, off + RdmaEngineNative.REPLY_OFF_INT);
                            int len = outReplies.get(ValueLayout.JAVA_INT, off + RdmaEngineNative.REPLY_OFF_LEN);
                            MemorySegment ptr = outReplies.get(ValueLayout.ADDRESS, off + RdmaEngineNative.REPLY_OFF_PTR);
                            String msg = RdmaEngineNative.readString(ptr, len);
                            results.add(errCode < 0L ? new RdmaException(msg) : new ValkeyCommandException(msg));
                        } else {
                            results.add(RdmaEngineNative.decodeReply(outReplies, off, false));
                        }
                    }
                    return results;
                } finally {
                    RdmaEngineNative.clusterBatchFreeReplies(outReplies, got);
                }
            } finally {
                RdmaEngineNative.clusterBatchFree(cBatch);
            }
        } finally {
            endCall();
        }
    }

    private CommandListener.CommandContext clusterListenerCtx(String cmd, boolean batch, int batchSize) {
        return new CommandListener.CommandContext(cmd, seedHost, seedPort, options.getTransport(), batch, batchSize);
    }

    private static Object safeClusterOnStart(CommandListener l, CommandListener.CommandContext ctx) {
        try {
            return l.onCommandStart(ctx);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static void safeClusterOnSuccess(CommandListener l, CommandListener.CommandContext ctx, Object tok, long t0) {
        try {
            l.onCommandSuccess(ctx, tok, System.nanoTime() - t0);
        } catch (RuntimeException ignored) {
        }
    }

    private static void safeClusterOnError(CommandListener l, CommandListener.CommandContext ctx, Object tok, long t0,
            Throwable err) {
        try {
            l.onCommandError(ctx, tok, System.nanoTime() - t0, err);
        } catch (RuntimeException ignored) {
        }
    }

    public String get(String key) {
        Preconditions.notNull(key, "Key must not be null");
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return getCore(key);
        }
        CommandListener.CommandContext ctx = clusterListenerCtx("GET", false, 1);
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        String res;
        try {
            res = getCore(key);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private String getCore(String key) {
        if (javaBackend != null) {
            Object v = javaBackend.execute(key, new String[] { "GET", key });
            return v != null ? v.toString() : null;
        }
        MemorySegment h = beginCall();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "GET", key }, "Cluster GET failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_NIL) {
                    return null;
                }
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new ValkeyCommandException(RdmaEngineNative.readReplyError(replySlot));
                }
                if (type != RdmaEngineNative.REPLY_STRING) {
                    throw new RdmaException("Cluster GET failed: unexpected reply type " + type);
                }
                int len = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_LEN);
                MemorySegment ptr = replySlot.get(ValueLayout.ADDRESS, RdmaEngineNative.REPLY_OFF_PTR);
                return RdmaEngineNative.readString(ptr, len);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        } finally {
            endCall();
        }
    }

    public String set(String key, String value) {
        return set(key, value, 0L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public boolean set(String key, String value, long pxMs, int setFlags) {
        Preconditions.notNull(key, "Key must not be null");
        Preconditions.notNull(value, "Value must not be null");
        if (pxMs < 0L) {
            throw new IllegalArgumentException("Expiry millis must be >= 0, got: " + pxMs);
        }
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return setCore(key, value, pxMs, setFlags);
        }
        CommandListener.CommandContext ctx = clusterListenerCtx("SET", false, 1);
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        boolean res;
        try {
            res = setCore(key, value, pxMs, setFlags);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private boolean setCore(String key, String value, long pxMs, int setFlags) {
        List<String> cmd = new ArrayList<>(6);
        cmd.add("SET");
        cmd.add(key);
        cmd.add(value);
        if (pxMs > 0) {
            cmd.add("PX");
            cmd.add(Long.toString(pxMs));
        }
        if (setFlags == RdmaEngineNative.SET_FLAG_NX) {
            cmd.add("NX");
        } else if (setFlags == RdmaEngineNative.SET_FLAG_XX) {
            cmd.add("XX");
        }
        if (javaBackend != null) {
            Object v = javaBackend.execute(key, cmd.toArray(new String[0]));
            return v != null;
        }
        MemorySegment h = beginCall();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, cmd.toArray(new String[0]), "Cluster SET failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_NIL) {
                    return false;
                }
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new ValkeyCommandException(RdmaEngineNative.readReplyError(replySlot));
                }
                return true;
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        } finally {
            endCall();
        }
    }

    public long del(String key) {
        Preconditions.notNull(key, "Key must not be null");
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return delCore(key);
        }
        CommandListener.CommandContext ctx = clusterListenerCtx("DEL", false, 1);
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        long res;
        try {
            res = delCore(key);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private long delCore(String key) {
        if (javaBackend != null) {
            Object v = javaBackend.execute(key, new String[] { "DEL", key });
            return v instanceof Number n ? n.longValue() : 0L;
        }
        MemorySegment h = beginCall();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "DEL", key }, "Cluster DEL failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new ValkeyCommandException(RdmaEngineNative.readReplyError(replySlot));
                }
                return replySlot.get(ValueLayout.JAVA_LONG, RdmaEngineNative.REPLY_OFF_INT);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        } finally {
            endCall();
        }
    }

    public long incrBy(String key, long delta) {
        Preconditions.notNull(key, "Key must not be null");
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return incrByCore(key, delta);
        }
        CommandListener.CommandContext ctx = clusterListenerCtx("INCRBY", false, 1);
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        long res;
        try {
            res = incrByCore(key, delta);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private long incrByCore(String key, long delta) {
        if (javaBackend != null) {
            Object v = javaBackend.execute(key, new String[] { "INCRBY", key, Long.toString(delta) });
            return v instanceof Number n ? n.longValue() : 0L;
        }
        MemorySegment h = beginCall();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "INCRBY", key, Long.toString(delta) },
                    "Cluster INCRBY failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new ValkeyCommandException(RdmaEngineNative.readReplyError(replySlot));
                }
                return replySlot.get(ValueLayout.JAVA_LONG, RdmaEngineNative.REPLY_OFF_INT);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        } finally {
            endCall();
        }
    }

    public Object execute(String routingKey, String... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        CommandListener l = options.getCommandListener();
        if (l == null) {
            return executeCore(routingKey, args);
        }
        String cmdUpper = args[0] != null ? args[0].toUpperCase(java.util.Locale.ROOT) : "";
        CommandListener.CommandContext ctx = clusterListenerCtx(cmdUpper, false, 1);
        Object tok = safeClusterOnStart(l, ctx);
        long t0 = System.nanoTime();
        Object res;
        try {
            res = executeCore(routingKey, args);
        } catch (Throwable err) {
            safeClusterOnError(l, ctx, tok, t0, err);
            throw err;
        }
        safeClusterOnSuccess(l, ctx, tok, t0);
        return res;
    }

    private Object executeCore(String routingKey, String... args) {
        if (javaBackend != null) {
            return javaBackend.execute(routingKey, args);
        }
        MemorySegment h = beginCall();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, routingKey, args, "Cluster exec failed");
            try {
                return RdmaEngineNative.decodeReply(replySlot, 0L, false);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        } finally {
            endCall();
        }
    }

    private static MemorySegment execIntoReply(Arena a, MemorySegment handle, String routingKey, String[] args,
            String errPrefix) {
        byte[] rkBytes = routingKey != null ? routingKey.getBytes(StandardCharsets.UTF_8) : null;
        byte[][] argBytes = new byte[args.length][];
        long totalBytes = rkBytes != null ? rkBytes.length : 0L;
        for (int i = 0; i < args.length; i++) {
            Preconditions.notNull(args[i], "Command argument must not be null");
            argBytes[i] = args[i].getBytes(StandardCharsets.UTF_8);
            totalBytes += argBytes[i].length;
            if (totalBytes > ValkeyRdmaConnection.MAX_ARG_BUF_BYTES) {
                throw new IllegalArgumentException("Cluster command arguments exceed maximum allowed size");
            }
        }

        MemorySegment buf = a.allocate(Math.max(1L, totalBytes));
        MemorySegment argvPtrs = a.allocate(ValueLayout.ADDRESS, args.length);
        MemorySegment argvLens = a.allocate(ValueLayout.JAVA_INT, args.length);
        MemorySegment replySlot = a.allocate(RdmaEngineNative.REPLY_SIZE);

        long offset = 0L;
        int rkLen = 0;
        MemorySegment rkSeg = MemorySegment.NULL;
        if (rkBytes != null && rkBytes.length > 0) {
            MemorySegment.copy(rkBytes, 0, buf, ValueLayout.JAVA_BYTE, 0L, rkBytes.length);
            rkSeg = buf.asSlice(0L, rkBytes.length);
            rkLen = rkBytes.length;
            offset = rkBytes.length;
        }

        for (int i = 0; i < args.length; i++) {
            byte[] b = argBytes[i];
            if (b.length > 0) {
                MemorySegment.copy(b, 0, buf, ValueLayout.JAVA_BYTE, offset, b.length);
            }
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, b.length > 0 ? buf.asSlice(offset, b.length) : buf.asSlice(0L, 0L));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, b.length);
            offset += b.length;
        }

        int rc = RdmaEngineNative.clusterExec(handle, rkSeg, rkLen, args.length, argvPtrs, argvLens, replySlot);
        if (rc != RdmaNative.OK) {
            try {
                String msg = RdmaEngineNative.readReplyError(replySlot);
                if (msg == null || msg.isEmpty()) {
                    msg = RdmaEngineNative.clusterLastError(handle);
                }
                throw new RdmaException(errPrefix + ": " + msg);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
        return replySlot;
    }

    private MemorySegment beginCall() {
        synchronized (lifecycleLock) {
            if (closing || destroyed || clusterHandle == null) {
                throw new RdmaException("ValkeyRdmaClusterClient is closed");
            }
            inFlight++;
            return clusterHandle;
        }
    }

    private void endCall() {
        MemorySegment toClose = null;
        Arena arenaToClose = null;
        synchronized (lifecycleLock) {
            inFlight--;
            if (closing && inFlight == 0 && !destroyed) {
                destroyed = true;
                toClose = clusterHandle;
                clusterHandle = null;
                arenaToClose = upcallArena;
                upcallArena = null;
            }
        }
        if (toClose != null) {
            RdmaEngineNative.clusterClose(toClose);
        }
        if (arenaToClose != null) {
            arenaToClose.close();
        }
    }

    @Override
    public void close() {
        if (javaBackend != null) {
            javaBackend.close();
            return;
        }
        MemorySegment toClose = null;
        Arena arenaToClose = null;
        synchronized (lifecycleLock) {
            if (closing) {
                return;
            }
            closing = true;
            if (inFlight == 0 && !destroyed) {
                destroyed = true;
                toClose = clusterHandle;
                clusterHandle = null;
                arenaToClose = upcallArena;
                upcallArena = null;
            } else if (!destroyed && clusterHandle != null) {
                /* Interrupt while holding lifecycleLock so endCall() cannot free clusterHandle concurrently. */
                RdmaEngineNative.clusterInterrupt(clusterHandle);
            }
        }
        if (toClose != null) {
            RdmaEngineNative.clusterClose(toClose);
        }
        if (arenaToClose != null) {
            arenaToClose.close();
        }
    }

}
