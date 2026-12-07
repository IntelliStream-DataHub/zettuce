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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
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

    private static final int LIFECYCLE_CLOSING = 0x8000_0000;

    private static final VarHandle LIFECYCLE_STATE;

    /** Precomputed 256-entry CRC16-CCITT (XMODEM, poly 0x1021) table matching C {@code valkey_rdma_key_slot}. */
    private static final int[] CRC16_TABLE = new int[256];

    static {
        try {
            LIFECYCLE_STATE = MethodHandles.lookup().findVarHandle(ValkeyRdmaClusterClient.class, "lifecycleState", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
        for (int i = 0; i < 256; i++) {
            int crc = i << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc = ((crc & 0x8000) != 0) ? ((crc << 1) ^ 0x1021) & 0xFFFF : (crc << 1) & 0xFFFF;
            }
            CRC16_TABLE[i] = crc;
        }
    }

    private static final int SCRATCH_INIT_ARG_BYTES = 16384;

    private static final int SCRATCH_MAX_ARG_BYTES = 65536;

    /** Max UTF-16 char count guaranteed to fit in SCRATCH_MAX_ARG_BYTES even at worst-case 3-byte UTF-8. */
    private static final int SCRATCH_MAX_FAST_CHARS = 16384;

    private static final int SCRATCH_MAX_ARGC = 64;

    private static final int SCRATCH_MAX_BATCH_REPLIES = 256;

    private static final int ASCII_BULK_COPY_THRESHOLD = 64;

    /**
     * Thread-local off-heap scratch segments backed by an auto-collected {@link Arena#ofAuto()} so hot cluster
     * commands and shard batches avoid per-call {@link Arena#ofConfined()} and {@code byte[]} allocations.
     */
    private static final class ClusterScratch {

        final Arena arena = Arena.ofAuto();

        MemorySegment argBuf = arena.allocate(SCRATCH_INIT_ARG_BYTES, 8L);

        final MemorySegment argvPtrs = arena.allocate(ValueLayout.ADDRESS, SCRATCH_MAX_ARGC);

        final MemorySegment argvLens = arena.allocate(ValueLayout.JAVA_INT, SCRATCH_MAX_ARGC);

        final MemorySegment replySlot = arena.allocate(RdmaEngineNative.REPLY_SIZE, 8L);

        final MemorySegment outPtr = arena.allocate(ValueLayout.ADDRESS);

        final MemorySegment outLen = arena.allocate(ValueLayout.JAVA_INT);

        final MemorySegment outLong = arena.allocate(ValueLayout.JAVA_LONG);

        MemorySegment batchReplyBuf;

        int batchReplyCap;

        boolean inUse;

        void ensureArgCapacity(long needed) {
            if (argBuf.byteSize() < needed) {
                long ncap = Math.min(SCRATCH_MAX_ARG_BYTES, Math.max(needed, argBuf.byteSize() * 2L));
                argBuf = arena.allocate(ncap, 8L);
            }
        }

        MemorySegment ensureBatchReplyBuf(int count) {
            if (batchReplyBuf == null || batchReplyCap < count) {
                int ncap = Math.min(SCRATCH_MAX_BATCH_REPLIES, Math.max(64, Math.max(count, batchReplyCap * 2)));
                batchReplyBuf = arena.allocate(RdmaEngineNative.REPLY_SIZE * ncap, 8L);
                batchReplyCap = ncap;
            }
            return batchReplyBuf;
        }

        int writeArgString(long offset, String s) {
            int len = s.length();
            if (len == 0) {
                return 0;
            }
            if (len <= ASCII_BULK_COPY_THRESHOLD) {
                for (int i = 0; i < len; i++) {
                    char ch = s.charAt(i);
                    if (ch >= 0x80) {
                        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
                        MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
                        return bytes.length;
                    }
                    argBuf.set(ValueLayout.JAVA_BYTE, offset + i, (byte) ch);
                }
                return len;
            }
            if (RdmaRespCodec.isAscii(s)) {
                byte[] bytes = s.getBytes(StandardCharsets.ISO_8859_1);
                MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
                return bytes.length;
            }
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
            return bytes.length;
        }
    }

    private static final ThreadLocal<ClusterScratch> SCRATCH = ThreadLocal.withInitial(ClusterScratch::new);

    /**
     * Return the calling platform thread's reusable off-heap scratch, or {@code null} for virtual threads
     * (so short-lived Loom virtual threads never allocate 16+ KiB of GC-reclaimed {@code Arena.ofAuto()} memory).
     */
    private static ClusterScratch borrowScratchIfPlatform() {
        if (Thread.currentThread().isVirtual()) {
            return null;
        }
        ClusterScratch s = SCRATCH.get();
        if (s.inUse) {
            return null;
        }
        s.inUse = true;
        return s;
    }

    private final Object lifecycleLock = new Object();

    private final JavaClusterBackend javaBackend;

    private final RdmaConnectionOptions options;

    private final String seedHost;

    private final int seedPort;

    private volatile MemorySegment clusterHandle;

    private Arena upcallArena;

    private volatile int lifecycleState;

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
     * Compute the Valkey Cluster hash slot (0..16383) using CRC16-CCITT (XMODEM, poly 0x1021), respecting
     * {@code {hash-tag}}. Pure zero-allocation fast path for ASCII keys, identical to C {@code valkey_rdma_key_slot}.
     */
    public static int keySlot(String key) {
        Preconditions.notNull(key, "Key must not be null");
        int len = key.length();
        int start = 0;
        int end = len;
        int open = key.indexOf('{');
        if (open >= 0) {
            int close = key.indexOf('}', open + 1);
            if (close > open + 1) {
                start = open + 1;
                end = close;
            }
        }
        int crc = 0;
        for (int i = start; i < end; i++) {
            char ch = key.charAt(i);
            if (ch >= 0x80) {
                return keySlotJava(key.getBytes(StandardCharsets.UTF_8));
            }
            crc = ((crc << 8) ^ CRC16_TABLE[((crc >>> 8) ^ ch) & 0xFF]) & 0xFFFF;
        }
        return crc & 0x3FFF;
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
            crc = ((crc << 8) ^ CRC16_TABLE[((crc >>> 8) ^ (key[i] & 0xFF)) & 0xFF]) & 0xFFFF;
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
            ClusterScratch s = borrowScratchIfPlatform();
            boolean useScratch = (s != null);
            try {
                int n = commands.size();
                for (int ci = 0; ci < n; ci++) {
                    ValkeyRdmaClusterBatch.QueuedCommand q = commands.get(ci);
                    String rk = q.routingKey();
                    String[] args = q.args();
                    boolean rkMatchesArg1 = (rk != null && args.length > 1 && rk == args[1]);
                    long totalChars = (rk != null && !rkMatchesArg1) ? rk.length() : 0L;
                    for (int i = 0; i < args.length; i++) {
                        totalChars += args[i].length();
                    }
                    int arc;
                    if (useScratch && args.length <= SCRATCH_MAX_ARGC && totalChars <= SCRATCH_MAX_FAST_CHARS) {
                        s.ensureArgCapacity(Math.max(1L, totalChars * 3L));
                        MemorySegment buf = s.argBuf;
                        long off = 0L;
                        MemorySegment rkSeg = MemorySegment.NULL;
                        int rkLen = 0;
                        if (rk != null && !rkMatchesArg1 && !rk.isEmpty()) {
                            rkLen = s.writeArgString(0L, rk);
                            rkSeg = buf.asSlice(0L, rkLen);
                            off = rkLen;
                        }
                        for (int i = 0; i < args.length; i++) {
                            int len = s.writeArgString(off, args[i]);
                            MemorySegment slice = len > 0 ? buf.asSlice(off, len) : buf.asSlice(0L, 0L);
                            s.argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, slice);
                            s.argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
                            if (rkMatchesArg1 && i == 1 && len > 0) {
                                rkSeg = slice;
                                rkLen = len;
                            }
                            off += len;
                        }
                        arc = RdmaEngineNative.clusterBatchAdd(cBatch, rkSeg, rkLen, args.length, s.argvPtrs, s.argvLens);
                    } else {
                        arc = addBatchCommandConfined(cBatch, rk, args);
                    }
                    if (arc != RdmaNative.OK) {
                        throw new RdmaException("Cluster batch add failed: " + RdmaEngineNative.clusterLastError(h));
                    }
                }
                if (useScratch && n <= SCRATCH_MAX_BATCH_REPLIES) {
                    MemorySegment outReplies = s.ensureBatchReplyBuf(n);
                    return execAndDecodeClusterBatch(h, cBatch, outReplies, n);
                }
                try (Arena a = Arena.ofConfined()) {
                    MemorySegment outReplies = a.allocate(RdmaEngineNative.REPLY_SIZE * n, 8L);
                    return execAndDecodeClusterBatch(h, cBatch, outReplies, n);
                }
            } finally {
                if (useScratch) {
                    s.inUse = false;
                }
                RdmaEngineNative.clusterBatchFree(cBatch);
            }
        } finally {
            endCall();
        }
    }

    private static int addBatchCommandConfined(MemorySegment cBatch, String rk, String[] args) {
        try (Arena a = Arena.ofConfined()) {
            byte[] rkBytes = rk != null ? rk.getBytes(StandardCharsets.UTF_8) : null;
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
            return RdmaEngineNative.clusterBatchAdd(cBatch, rkSeg, rkLen, args.length, argvPtrs, argvLens);
        }
    }

    private static List<Object> execAndDecodeClusterBatch(MemorySegment h, MemorySegment cBatch, MemorySegment outReplies,
            int n) {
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
        try {
            ClusterScratch s = (key.length() <= SCRATCH_MAX_FAST_CHARS) ? borrowScratchIfPlatform() : null;
            if (s != null) {
                try {
                    s.ensureArgCapacity(Math.max(1L, key.length() * 3L));
                    int klen = s.writeArgString(0L, key);
                    int rc = RdmaEngineNative.clusterGet(h, s.argBuf, klen, s.outPtr, s.outLen);
                    return finishClusterGet(h, rc, s.outPtr, s.outLen);
                } finally {
                    s.inUse = false;
                }
            }
            try (Arena a = Arena.ofConfined()) {
                byte[] kb = key.getBytes(StandardCharsets.UTF_8);
                MemorySegment kseg = a.allocate(Math.max(1L, kb.length));
                if (kb.length > 0) {
                    MemorySegment.copy(kb, 0, kseg, ValueLayout.JAVA_BYTE, 0L, kb.length);
                }
                MemorySegment outPtr = a.allocate(ValueLayout.ADDRESS);
                MemorySegment outLen = a.allocate(ValueLayout.JAVA_INT);
                int rc = RdmaEngineNative.clusterGet(h, kseg, kb.length, outPtr, outLen);
                return finishClusterGet(h, rc, outPtr, outLen);
            }
        } finally {
            endCall();
        }
    }

    private static String finishClusterGet(MemorySegment h, int rc, MemorySegment outPtr, MemorySegment outLen) {
        if (rc == 0) {
            return null;
        }
        if (rc == 1) {
            MemorySegment ptr = outPtr.get(ValueLayout.ADDRESS, 0L);
            int len = outLen.get(ValueLayout.JAVA_INT, 0L);
            try {
                return RdmaEngineNative.readString(ptr, len);
            } finally {
                RdmaEngineNative.bufferFree(ptr);
            }
        }
        String err = RdmaEngineNative.clusterLastError(h);
        if (rc == RdmaNative.SERVER_ERR) {
            throw new ValkeyCommandException(err);
        }
        throw new RdmaException("Cluster GET failed: " + err);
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
        if (javaBackend != null) {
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
            Object v = javaBackend.execute(key, cmd.toArray(new String[0]));
            return v != null;
        }
        MemorySegment h = beginCall();
        try {
            long totalChars = (long) key.length() + (long) value.length();
            ClusterScratch s = (totalChars <= SCRATCH_MAX_FAST_CHARS) ? borrowScratchIfPlatform() : null;
            if (s != null) {
                try {
                    s.ensureArgCapacity(Math.max(1L, totalChars * 3L));
                    int klen = s.writeArgString(0L, key);
                    int vlen = s.writeArgString(klen, value);
                    MemorySegment vseg = vlen > 0 ? s.argBuf.asSlice(klen, vlen) : s.argBuf.asSlice(0L, 0L);
                    int rc = RdmaEngineNative.clusterSet(h, s.argBuf, klen, vseg, vlen, pxMs, setFlags);
                    return finishClusterSet(h, rc);
                } finally {
                    s.inUse = false;
                }
            }
            try (Arena a = Arena.ofConfined()) {
                byte[] kb = key.getBytes(StandardCharsets.UTF_8);
                byte[] vb = value.getBytes(StandardCharsets.UTF_8);
                long totalBytes = (long) kb.length + (long) vb.length;
                if (totalBytes > ValkeyRdmaConnection.MAX_ARG_BUF_BYTES) {
                    throw new IllegalArgumentException("Cluster SET arguments exceed maximum allowed size");
                }
                MemorySegment buf = a.allocate(Math.max(1L, totalBytes));
                if (kb.length > 0) {
                    MemorySegment.copy(kb, 0, buf, ValueLayout.JAVA_BYTE, 0L, kb.length);
                }
                if (vb.length > 0) {
                    MemorySegment.copy(vb, 0, buf, ValueLayout.JAVA_BYTE, kb.length, vb.length);
                }
                MemorySegment vseg = vb.length > 0 ? buf.asSlice(kb.length, vb.length) : buf.asSlice(0L, 0L);
                int rc = RdmaEngineNative.clusterSet(h, buf, kb.length, vseg, vb.length, pxMs, setFlags);
                return finishClusterSet(h, rc);
            }
        } finally {
            endCall();
        }
    }

    private static boolean finishClusterSet(MemorySegment h, int rc) {
        if (rc == 1) {
            return true;
        }
        if (rc == 0) {
            return false;
        }
        String err = RdmaEngineNative.clusterLastError(h);
        if (rc == RdmaNative.SERVER_ERR) {
            throw new ValkeyCommandException(err);
        }
        throw new RdmaException("Cluster SET failed: " + err);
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
        try {
            ClusterScratch s = (key.length() <= SCRATCH_MAX_FAST_CHARS) ? borrowScratchIfPlatform() : null;
            if (s != null) {
                try {
                    s.ensureArgCapacity(Math.max(1L, key.length() * 3L));
                    int klen = s.writeArgString(0L, key);
                    int rc = RdmaEngineNative.clusterDel(h, s.argBuf, klen);
                    return finishClusterDel(h, rc);
                } finally {
                    s.inUse = false;
                }
            }
            try (Arena a = Arena.ofConfined()) {
                byte[] kb = key.getBytes(StandardCharsets.UTF_8);
                MemorySegment kseg = a.allocate(Math.max(1L, kb.length));
                if (kb.length > 0) {
                    MemorySegment.copy(kb, 0, kseg, ValueLayout.JAVA_BYTE, 0L, kb.length);
                }
                int rc = RdmaEngineNative.clusterDel(h, kseg, kb.length);
                return finishClusterDel(h, rc);
            }
        } finally {
            endCall();
        }
    }

    private static long finishClusterDel(MemorySegment h, int rc) {
        if (rc >= 0) {
            return rc;
        }
        String err = RdmaEngineNative.clusterLastError(h);
        if (rc == RdmaNative.SERVER_ERR) {
            throw new ValkeyCommandException(err);
        }
        throw new RdmaException("Cluster DEL failed: " + err);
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
        try {
            ClusterScratch s = (key.length() <= SCRATCH_MAX_FAST_CHARS) ? borrowScratchIfPlatform() : null;
            if (s != null) {
                try {
                    s.ensureArgCapacity(Math.max(1L, key.length() * 3L));
                    int klen = s.writeArgString(0L, key);
                    int rc = RdmaEngineNative.clusterIncrBy(h, s.argBuf, klen, delta, s.outLong);
                    return finishClusterIncrBy(h, rc, s.outLong);
                } finally {
                    s.inUse = false;
                }
            }
            try (Arena a = Arena.ofConfined()) {
                byte[] kb = key.getBytes(StandardCharsets.UTF_8);
                MemorySegment kseg = a.allocate(Math.max(1L, kb.length));
                if (kb.length > 0) {
                    MemorySegment.copy(kb, 0, kseg, ValueLayout.JAVA_BYTE, 0L, kb.length);
                }
                MemorySegment outVal = a.allocate(ValueLayout.JAVA_LONG);
                int rc = RdmaEngineNative.clusterIncrBy(h, kseg, kb.length, delta, outVal);
                return finishClusterIncrBy(h, rc, outVal);
            }
        } finally {
            endCall();
        }
    }

    private static long finishClusterIncrBy(MemorySegment h, int rc, MemorySegment outVal) {
        if (rc == RdmaNative.OK) {
            return outVal.get(ValueLayout.JAVA_LONG, 0L);
        }
        String err = RdmaEngineNative.clusterLastError(h);
        if (rc == RdmaNative.SERVER_ERR) {
            throw new ValkeyCommandException(err);
        }
        throw new RdmaException("Cluster INCRBY failed: " + err);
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
        try {
            long totalChars = routingKey != null ? routingKey.length() : 0L;
            for (int i = 0; i < args.length; i++) {
                Preconditions.notNull(args[i], "Command argument must not be null");
                totalChars += args[i].length();
            }
            ClusterScratch s = (args.length <= SCRATCH_MAX_ARGC && totalChars <= SCRATCH_MAX_FAST_CHARS)
                    ? borrowScratchIfPlatform()
                    : null;
            if (s != null) {
                try {
                    s.ensureArgCapacity(Math.max(1L, totalChars * 3L));
                    MemorySegment buf = s.argBuf;
                    long off = 0L;
                    MemorySegment rkSeg = MemorySegment.NULL;
                    int rkLen = 0;
                    if (routingKey != null && !routingKey.isEmpty()) {
                        rkLen = s.writeArgString(0L, routingKey);
                        rkSeg = buf.asSlice(0L, rkLen);
                        off = rkLen;
                    }
                    for (int i = 0; i < args.length; i++) {
                        int len = s.writeArgString(off, args[i]);
                        s.argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, len > 0 ? buf.asSlice(off, len) : buf.asSlice(0L, 0L));
                        s.argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
                        off += len;
                    }
                    int rc = RdmaEngineNative.clusterExec(h, rkSeg, rkLen, args.length, s.argvPtrs, s.argvLens, s.replySlot);
                    try {
                        if (rc != RdmaNative.OK) {
                            String msg = RdmaEngineNative.readReplyError(s.replySlot);
                            if (msg == null || msg.isEmpty()) {
                                msg = RdmaEngineNative.clusterLastError(h);
                            }
                            throw new RdmaException("Cluster exec failed: " + msg);
                        }
                        return RdmaEngineNative.decodeReply(s.replySlot, 0L, false);
                    } finally {
                        RdmaEngineNative.replyFree(s.replySlot);
                    }
                } finally {
                    s.inUse = false;
                }
            }
            try (Arena a = Arena.ofConfined()) {
                MemorySegment replySlot = execIntoReply(a, h, routingKey, args, "Cluster exec failed");
                try {
                    return RdmaEngineNative.decodeReply(replySlot, 0L, false);
                } finally {
                    RdmaEngineNative.replyFree(replySlot);
                }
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
        for (;;) {
            int s = lifecycleState;
            if (s < 0) {
                throw new RdmaException("ValkeyRdmaClusterClient is closed");
            }
            if (LIFECYCLE_STATE.compareAndSet(this, s, s + 1)) {
                MemorySegment h = clusterHandle;
                if (h == null) {
                    endCall();
                    throw new RdmaException("ValkeyRdmaClusterClient is closed");
                }
                return h;
            }
        }
    }

    private void endCall() {
        int after = ((int) LIFECYCLE_STATE.getAndAdd(this, -1)) - 1;
        if (after == LIFECYCLE_CLOSING) {
            finalizeDestroy();
        }
    }

    private void finalizeDestroy() {
        MemorySegment toClose;
        Arena arenaToClose;
        synchronized (lifecycleLock) {
            if (destroyed) {
                return;
            }
            destroyed = true;
            toClose = clusterHandle;
            clusterHandle = null;
            arenaToClose = upcallArena;
            upcallArena = null;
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
        int prev = (int) LIFECYCLE_STATE.getAndBitwiseOr(this, LIFECYCLE_CLOSING);
        if (prev < 0) {
            return;
        }
        if (prev == 0) {
            finalizeDestroy();
        } else {
            /* Interrupt while holding lifecycleLock so finalizeDestroy() cannot free clusterHandle concurrently. */
            synchronized (lifecycleLock) {
                if (!destroyed && clusterHandle != null) {
                    RdmaEngineNative.clusterInterrupt(clusterHandle);
                }
            }
        }
    }

}
