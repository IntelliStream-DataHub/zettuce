/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaConnection.java
 *      Standalone C-engine-backed Valkey-over-RDMA connection via Java 25 FFM.
 *
 * BIG PICTURE
 * -----------
 * Delegates RESP encoding, RDMA TX/RX memory region management, CQ polling,
 * pipelining, and RESP2/RESP3 reply parsing to the native C engine
 * (valkey_rdma_resp.c). Every hot command (PING, GET, SET, DEL, INCRBY, HGET,
 * HSET, and generic execute) crosses the FFM boundary ONCE using pre-allocated
 * off-heap scratch segments (zero Arena creation and zero malloc per call).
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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;


/**
 * Standalone, Netty-free, Lettuce-free Valkey-over-RDMA connection backed by the native C RESP/Batch engine via Java 25 FFM.
 * <p>
 * Not thread-safe (designed for single-threaded ownership or pooled access via {@link ValkeyRdmaPool}).
 *
 * @since 8.0
 */
public final class ValkeyRdmaConnection implements AutoCloseable {

    private final String host;

    private final int port;

    private final RdmaConnectionOptions options;

    private Arena scratchArena;

    private JavaTcpRespBackend javaBackend;

    private final ValkeyRdmaPool owningPool;

    private MemorySegment engHandle;

    /** Reusable off-heap scratch segments (zero per-call allocation). */
    private MemorySegment argBuf;

    private MemorySegment argvPtrs;

    private MemorySegment argvLens;

    private MemorySegment outPtr;

    private MemorySegment outLen;

    private MemorySegment outLong;

    private MemorySegment replySlot;

    private MemorySegment batchReplyBuf;

    private int batchReplyCap;

    private static final int LIFECYCLE_CLOSING = 0x8000_0000;

    private static final VarHandle LIFECYCLE_STATE;

    static {
        try {
            LIFECYCLE_STATE = MethodHandles.lookup().findVarHandle(ValkeyRdmaConnection.class, "lifecycleState", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** Sentinel returned by {@link #detachForPool} when a lease was already released. */
    static final ValkeyRdmaConnection DETACH_ALREADY_RELEASED = new ValkeyRdmaConnection();

    /** Sentinel returned by {@link #detachForPool} when a lease was evicted while another thread was in-flight. */
    static final ValkeyRdmaConnection DETACH_EVICTED_IN_FLIGHT = new ValkeyRdmaConnection();

    private final Object lifecycleLock = new Object();

    private volatile int lifecycleState;

    private boolean destroyed;

    private long batchGeneration;

    private boolean connectedCached;

    private boolean maybeInTx;

    private boolean batchDirty;

    /** Package-private timestamp used by {@link ValkeyRdmaPool} to avoid PooledEntry wrapper allocations. */
    long poolLastUsedNanos;

    private volatile boolean closed;

    private volatile boolean autoReconnect = true;

    private volatile RdmaConnectionOptions.Transport resolvedTransport;

    /** Private constructor for package-private detach sentinels only. */
    private ValkeyRdmaConnection() {
        this.host = "";
        this.port = 0;
        this.options = null;
        this.owningPool = null;
        this.destroyed = true;
        this.closed = true;
        this.lifecycleState = LIFECYCLE_CLOSING;
    }

    ValkeyRdmaConnection(String host, int port, RdmaConnectionOptions options) {
        Preconditions.notEmpty(host, "Host must not be empty");
        Preconditions.notNull(options, "Options must not be null");
        this.host = host;
        this.port = port;
        this.options = options;
        this.owningPool = null;

        boolean useJavaFallback = !RdmaNative.isNativeAvailable() || Boolean.getBoolean("zettuce.force.java.fallback");
        if (useJavaFallback) {
            this.scratchArena = null;
            this.argBuf = null;
            this.argvPtrs = null;
            this.argvLens = null;
            this.outPtr = null;
            this.outLen = null;
            this.outLong = null;
            this.replySlot = null;
            this.batchReplyCap = 0;
            this.batchReplyBuf = null;
            this.engHandle = null;
            this.javaBackend = new JavaTcpRespBackend(host, port, options);
        } else {
            this.javaBackend = null;
            // PL-4: Free scratchArena immediately if engineConnect() throws.
            Arena arena = Arena.ofShared();
            try {
                this.argBuf = arena.allocate(64 * 1024);
                this.argvPtrs = arena.allocate(ValueLayout.ADDRESS, 64);
                this.argvLens = arena.allocate(ValueLayout.JAVA_INT, 64);
                this.outPtr = arena.allocate(ValueLayout.ADDRESS);
                this.outLen = arena.allocate(ValueLayout.JAVA_INT);
                this.outLong = arena.allocate(ValueLayout.JAVA_LONG);
                this.replySlot = arena.allocate(RdmaEngineNative.REPLY_SIZE);
                this.batchReplyCap = 256;
                this.batchReplyBuf = arena.allocate(RdmaEngineNative.REPLY_SIZE * batchReplyCap);
                this.engHandle = RdmaEngineNative.engineConnect(host, port, options, arena);
            } catch (Throwable t) {
                arena.close();
                throw t;
            }
            this.scratchArena = arena;
        }
        /* Replay configured initial session state (AUTH -> HELLO 3 -> SELECT -> CLIENT SETNAME). */
        try {
            if (options.getCredentialsProvider() != null) {
                if (javaBackend != null) {
                    javaBackend.replayInitialSession();
                } else {
                    RdmaEngineNative.engineReplaySession(engHandle);
                }
            } else {
                if (options.getPassword() != null && !options.getPassword().isEmpty()) {
                    if (options.getUsername() != null && !options.getUsername().isEmpty()) {
                        auth(options.getUsername(), options.getPassword());
                    } else {
                        auth(options.getPassword());
                    }
                }
                if (options.getRespVersion() == 3) {
                    hello(3);
                }
                if (options.getDatabase() > 0) {
                    select(options.getDatabase());
                }
                if (options.getClientName() != null && !options.getClientName().isEmpty()) {
                    execute("CLIENT", "SETNAME", options.getClientName());
                }
            }
            // PL-1: Mark configured initial session state as the clean pool baseline.
            clearSessionChanged();
            this.connectedCached = true;
            this.maybeInTx = false;
            this.batchDirty = false;
            this.resolvedTransport = computeActiveTransportUnsafe();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    /**
     * Move-construct a fresh single-use lease (when {@code owningPool != null}) or an unowned pool-idle holder
     * (when {@code owningPool == null}) by transferring native handles and off-heap segments from {@code donor}
     * and permanently disarming {@code donor} (PL-2).
     */
    private ValkeyRdmaConnection(ValkeyRdmaPool owningPool, ValkeyRdmaConnection donor) {
        this.host = donor.host;
        this.port = donor.port;
        this.options = donor.options;
        this.owningPool = owningPool;
        this.scratchArena = donor.scratchArena;
        this.javaBackend = donor.javaBackend;
        this.engHandle = donor.engHandle;
        this.argBuf = donor.argBuf;
        this.argvPtrs = donor.argvPtrs;
        this.argvLens = donor.argvLens;
        this.outPtr = donor.outPtr;
        this.outLen = donor.outLen;
        this.outLong = donor.outLong;
        this.replySlot = donor.replySlot;
        this.batchReplyBuf = donor.batchReplyBuf;
        this.batchReplyCap = donor.batchReplyCap;
        this.batchGeneration = donor.batchGeneration;
        this.connectedCached = donor.connectedCached;
        this.maybeInTx = donor.maybeInTx;
        this.batchDirty = donor.batchDirty;
        this.resolvedTransport = donor.resolvedTransport;
        // Restore default autoReconnect when moving into or out of a pool so borrower changes don't leak.
        this.autoReconnect = true;

        donor.scratchArena = null;
        donor.javaBackend = null;
        donor.engHandle = null;
        donor.argBuf = null;
        donor.argvPtrs = null;
        donor.argvLens = null;
        donor.outPtr = null;
        donor.outLen = null;
        donor.outLong = null;
        donor.replySlot = null;
        donor.batchReplyBuf = null;
        donor.connectedCached = false;
        donor.maybeInTx = false;
        donor.batchDirty = false;
        donor.lifecycleState = LIFECYCLE_CLOSING;
        donor.destroyed = true;
        donor.closed = true;
    }

    static ValkeyRdmaConnection leaseFrom(ValkeyRdmaPool pool, ValkeyRdmaConnection backing) {
        return new ValkeyRdmaConnection(pool, backing);
    }

    boolean hasActiveBatch() {
        return batchDirty;
    }

    /**
     * Fast single-check helper called by {@link ValkeyRdmaPool#release} on a freshly detached, unshared backing
     * connection before returning it to the idle deque.
     */
    boolean isPoolReusableUnshared() {
        if (closed) {
            return false;
        }
        if (javaBackend != null) {
            return javaBackend.isOpen() && !javaBackend.sessionChanged();
        }
        return engHandle != null
                && connectedCached
                && RdmaEngineNative.engineIsConnected(engHandle)
                && !RdmaEngineNative.engineSessionChanged(engHandle);
    }

    /**
     * Detach a pooled lease without allocating a wrapper object (PL-2):
     * returns {@link #DETACH_ALREADY_RELEASED} on duplicate release, {@link #DETACH_EVICTED_IN_FLIGHT}
     * if another thread was still in-flight (interrupted & deferred destroy), or the detached unowned
     * backing {@link ValkeyRdmaConnection}.
     */
    ValkeyRdmaConnection detachForPool(ValkeyRdmaPool pool) {
        if (this.owningPool != pool) {
            throw new IllegalArgumentException("Connection does not belong to this ValkeyRdmaPool");
        }
        int prev = (int) LIFECYCLE_STATE.getAndBitwiseOr(this, LIFECYCLE_CLOSING);
        if (prev < 0) {
            return DETACH_ALREADY_RELEASED;
        }
        this.closed = true;
        if (prev != 0) {
            synchronized (lifecycleLock) {
                if (!destroyed) {
                    if (this.engHandle != null) {
                        RdmaEngineNative.engineInterrupt(this.engHandle);
                    }
                    if (this.javaBackend != null) {
                        this.javaBackend.interrupt();
                    }
                }
            }
            return DETACH_EVICTED_IN_FLIGHT;
        }
        return new ValkeyRdmaConnection(null, this);
    }

    public record Metrics(long txBytes, long rxBytes, long txOps, long rxWraps, long cqErrors, long commandsTotal,
            long commandsFailed, long reconnects, long retries, RdmaConnectionOptions.Transport activeTransport) {
    }

    public boolean isOpen() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.isOpen();
            }
            return engHandle != null && RdmaEngineNative.engineIsConnected(engHandle);
        } finally {
            endCall();
        }
    }

    public boolean isTls() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.isTls();
            }
            return engHandle != null && RdmaEngineNative.engineIsTls(engHandle);
        } finally {
            endCall();
        }
    }

    public RdmaConnectionOptions.Transport activeTransport() {
        beginCall();
        try {
            if (javaBackend != null) {
                return javaBackend.activeTransport();
            }
            return RdmaConnectionOptions.Transport.fromCode(RdmaEngineNative.engineTransport(engHandle));
        } finally {
            endCall();
        }
    }

    public boolean inTransaction() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.inTransaction();
            }
            return engHandle != null && RdmaEngineNative.engineInTransaction(engHandle);
        } finally {
            endCall();
        }
    }

    public boolean hasWatch() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.hasWatch();
            }
            return engHandle != null && RdmaEngineNative.engineHasWatch(engHandle);
        } finally {
            endCall();
        }
    }

    public boolean isSubscribed() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.isSubscribed();
            }
            return engHandle != null && RdmaEngineNative.engineIsSubscribed(engHandle);
        } finally {
            endCall();
        }
    }

    boolean sessionChanged() {
        if (!tryBeginCall()) {
            return false;
        }
        try {
            if (javaBackend != null) {
                return javaBackend.sessionChanged();
            }
            return engHandle != null && RdmaEngineNative.engineSessionChanged(engHandle);
        } finally {
            endCall();
        }
    }

    void clearSessionChanged() {
        if (!tryBeginCall()) {
            return;
        }
        try {
            if (javaBackend != null) {
                javaBackend.clearSessionChanged();
            } else if (engHandle != null) {
                RdmaEngineNative.engineClearSessionChanged(engHandle);
            }
        } finally {
            endCall();
        }
    }

    private boolean inTransactionOrWatchUnsafe() {
        if (javaBackend != null) {
            return javaBackend.inTransaction() || javaBackend.hasWatch();
        }
        return engHandle != null
                && (RdmaEngineNative.engineInTransaction(engHandle) || RdmaEngineNative.engineHasWatch(engHandle));
    }

    private static boolean cmdMayEnterTx(String cmd) {
        if (cmd == null || cmd.length() != 5) {
            return false;
        }
        char c0 = cmd.charAt(0);
        return c0 == 'M' || c0 == 'm' || c0 == 'W' || c0 == 'w';
    }

    private static boolean cmdBytesMayEnterTx(byte[] cmd) {
        if (cmd == null || cmd.length != 5) {
            return false;
        }
        byte c0 = cmd[0];
        return c0 == 'M' || c0 == 'm' || c0 == 'W' || c0 == 'w';
    }

    private boolean isConnectedUnsafe() {
        if (javaBackend != null) {
            return javaBackend.isOpen();
        }
        return engHandle != null && RdmaEngineNative.engineIsConnected(engHandle);
    }

    private void syncStateAfterError() {
        connectedCached = isConnectedUnsafe();
        if (maybeInTx) {
            maybeInTx = inTransactionOrWatchUnsafe();
        }
    }

    public Metrics metrics() {
        beginCall();
        try {
            if (javaBackend != null) {
                return javaBackend.metrics();
            }
            try (Arena a = Arena.ofConfined()) {
                MemorySegment m = a.allocate(RdmaEngineNative.METRICS_SIZE);
                RdmaEngineNative.engineGetMetrics(engHandle, m);
                return new Metrics(m.get(ValueLayout.JAVA_LONG, 0), m.get(ValueLayout.JAVA_LONG, 8),
                        m.get(ValueLayout.JAVA_LONG, 16), m.get(ValueLayout.JAVA_LONG, 24), m.get(ValueLayout.JAVA_LONG, 32),
                        m.get(ValueLayout.JAVA_LONG, 40), m.get(ValueLayout.JAVA_LONG, 48), m.get(ValueLayout.JAVA_LONG, 56),
                        m.get(ValueLayout.JAVA_LONG, 64),
                        RdmaConnectionOptions.Transport.fromCode(m.get(ValueLayout.JAVA_INT, 72)));
            }
        } finally {
            endCall();
        }
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    /** Wrap this connection in a strongly-typed {@link ZettuceTypedConnection} using {@code codec}. */
    public <K, V> ZettuceTypedConnection<K, V> withCodec(ZettuceCodec<K, V> codec) {
        return new ZettuceTypedConnection<>(this, codec);
    }

    public boolean isAutoReconnect() {
        return autoReconnect;
    }

    public void setAutoReconnect(boolean autoReconnect) {
        this.autoReconnect = autoReconnect;
    }

    /**
     * Reconnect to the same endpoint with exponential backoff + jitter and replay HELLO/AUTH/SELECT/CLIENT SETNAME.
     */
    public void reconnect() {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.reconnect();
                this.connectedCached = true;
                this.maybeInTx = inTransactionOrWatchUnsafe();
                this.batchDirty = false;
                this.resolvedTransport = computeActiveTransportUnsafe();
                return;
            }
            if (this.engHandle == null) {
                this.engHandle = RdmaEngineNative.engineConnect(host, port, options, this.scratchArena);
                this.connectedCached = true;
                this.maybeInTx = false;
                this.batchDirty = false;
                this.resolvedTransport = computeActiveTransportUnsafe();
                return;
            }
            RdmaEngineNative.engineReconnect(this.engHandle);
            this.connectedCached = true;
            this.maybeInTx = inTransactionOrWatchUnsafe();
            this.batchDirty = false;
            this.resolvedTransport = computeActiveTransportUnsafe();
        } finally {
            endCall();
        }
    }

    /** Pure read-only commands safe for replica routing (shared with {@link JavaClusterBackend}). */
    static final java.util.Set<String> REPLICA_ROUTABLE_CMDS = java.util.Set.of(
            "PING", "ECHO", "GET", "MGET", "STRLEN", "EXISTS", "TTL", "PTTL",
            "TYPE", "HGET", "HMGET", "HGETALL", "HEXISTS", "HLEN", "HKEYS", "HVALS",
            "LLEN", "LRANGE", "LINDEX", "SCARD", "SMEMBERS", "SISMEMBER",
            "ZCARD", "ZSCORE", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZRANK",
            "ZREVRANK", "ZCOUNT", "GETRANGE", "BITCOUNT", "GETBIT", "BITPOS",
            "PFCOUNT", "GEOPOS", "GEODIST", "GEOSEARCH", "XRANGE", "XREVRANGE",
            "XLEN", "DBSIZE", "FCALL_RO", "EVAL_RO", "EVALSHA_RO");

    private static final java.util.Set<String> EXTRA_IDEMPOTENT_READ_CMDS = java.util.Set.of(
            "HTTL", "HPTTL", "XPENDING", "INFO", "TIME", "SCAN", "HSCAN", "SSCAN", "ZSCAN");

    static boolean isSafeIdempotentCommand(String cmdUpper) {
        return cmdUpper != null
                && (REPLICA_ROUTABLE_CMDS.contains(cmdUpper) || EXTRA_IDEMPOTENT_READ_CMDS.contains(cmdUpper));
    }

    private boolean canRetryMidFlight(boolean idempotent) {
        if (closed || !autoReconnect || (maybeInTx && inTransactionOrWatchUnsafe())) {
            return false;
        }
        return switch (options.getRetryPolicy()) {
            case NONE -> false;
            case SAFE_ONLY -> idempotent;
            case ALWAYS -> true;
        };
    }

    private void ensureConnected() {
        if (!closed && connectedCached && javaBackend == null) {
            return;
        }
        ensureConnectedSlow(null);
    }

    private void ensureConnectedForCommand(String cmd) {
        if (!closed && connectedCached && javaBackend == null) {
            return;
        }
        ensureConnectedSlow(cmd);
    }

    private void ensureConnectedSlow(String cmd) {
        if (closed) {
            throw new RdmaException("ValkeyRdmaConnection is closed");
        }
        if (isConnectedUnsafe()) {
            connectedCached = true;
            return;
        }
        if (inTransactionOrWatchUnsafe()) {
            if (cmd != null && ("EXEC".equalsIgnoreCase(cmd) || "DISCARD".equalsIgnoreCase(cmd))) {
                if (javaBackend != null) {
                    javaBackend.clearTxState();
                } else if (engHandle != null) {
                    RdmaEngineNative.engineClearTxState(engHandle);
                }
                maybeInTx = false;
                throw new RdmaException("Connection dropped during MULTI/WATCH transaction; transaction aborted");
            }
            throw new RdmaException(
                    "Connection dropped during MULTI/WATCH transaction; send EXEC, DISCARD, or call reconnect()");
        }
        if (autoReconnect) {
            reconnect();
        } else {
            throw new RdmaException("ValkeyRdmaConnection is disconnected");
        }
    }

    /**
     * Package-private in-flight native handle lease for {@link ValkeyRdmaPubSub} (LC-1).
     * Every successful {@link #acquireNativeHandle()} MUST be paired with {@link #releaseNativeHandle()} in a finally block.
     */
    MemorySegment acquireNativeHandle() {
        beginCall();
        if (engHandle == null) {
            endCall();
            throw new RdmaException("Native RDMA engine handle is unavailable");
        }
        return engHandle;
    }

    void releaseNativeHandle() {
        endCall();
    }

    private RdmaConnectionOptions.Transport computeActiveTransportUnsafe() {
        if (javaBackend != null) {
            return javaBackend.activeTransport();
        }
        if (engHandle != null && !engHandle.equals(MemorySegment.NULL)) {
            return RdmaConnectionOptions.Transport.fromCode(RdmaEngineNative.engineTransport(engHandle));
        }
        return options.getTransport();
    }

    private CommandListener.CommandContext listenerContext(String command, boolean batch, int batchSize) {
        RdmaConnectionOptions.Transport t = this.resolvedTransport;
        return new CommandListener.CommandContext(command, host, port, t != null ? t : options.getTransport(), batch, batchSize);
    }

    private static Object safeOnStart(CommandListener listener, CommandListener.CommandContext ctx) {
        try {
            return listener.onCommandStart(ctx);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static void safeOnSuccess(CommandListener listener, CommandListener.CommandContext ctx, Object token, long startNs) {
        try {
            listener.onCommandSuccess(ctx, token, System.nanoTime() - startNs);
        } catch (RuntimeException ignored) {
        }
    }

    private static void safeOnError(CommandListener listener, CommandListener.CommandContext ctx, Object token, long startNs,
            Throwable err) {
        try {
            listener.onCommandError(ctx, token, System.nanoTime() - startNs, err);
        } catch (RuntimeException ignored) {
        }
    }

    /**
     * Wait up to {@code timeoutMs} for a single unsolicited RESP3 Push frame (e.g. {@code CLIENT TRACKING}
     * invalidation). Returns {@code null} on timeout, or throws {@link RdmaException} on disconnect/EOF/error.
     */
    public Object pollPush(int timeoutMs) {
        beginCall();
        try {
            if (javaBackend != null) {
                return javaBackend.pollPush(timeoutMs);
            }
            int rc = RdmaEngineNative.enginePollPush(engHandle, timeoutMs, replySlot);
            if (rc == 0) {
                return null;
            }
            if (rc < 0) {
                syncStateAfterError();
                throw new RdmaException("pollPush failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
            return RdmaEngineNative.decodeReply(replySlot, 0L, false, false);
        } finally {
            endCall();
        }
    }

    /**
     * Transmit a raw RESP PING without reading the reply so a dedicated RESP3 push-polling connection can perform
     * liveness heartbeats without discarding interleaved invalidation push frames.
     */
    public void sendPing() {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.sendPing();
                return;
            }
            int rc = RdmaEngineNative.engineSendPing(engHandle);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("sendPing failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    /*
     * ===================================================================== Strings & Keys
     * =====================================================================
     */

    private RuntimeException commandFailure(int rc, String op) {
        String err = RdmaEngineNative.engineLastError(engHandle);
        if (rc == RdmaNative.SERVER_ERR) {
            return new ValkeyCommandException(err);
        }
        return new RdmaException(op + " failed: " + err);
    }

    public String ping() {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return pingCore();
        }
        CommandListener.CommandContext ctx = listenerContext("PING", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        String res;
        try {
            res = pingCore();
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private String pingCore() {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                Object res = javaBackend.executeStrings(autoReconnect, true, "PING");
                return res != null ? res.toString() : "PONG";
            }
            int rc = RdmaEngineNative.cmdPing(engHandle);
            if (rc != RdmaNative.OK) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(true) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdPing(engHandle);
                        if (rc != RdmaNative.OK && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc != RdmaNative.OK) {
                    throw commandFailure(rc, "PING");
                }
            }
            return "PONG";
        } finally {
            endCall();
        }
    }

    public String echo(String message) {
        return (String) execute("ECHO", message);
    }

    public String get(String key) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return getCore(key);
        }
        CommandListener.CommandContext ctx = listenerContext("GET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        String res;
        try {
            res = getCore(key);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private String getCore(String key) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                Object res = javaBackend.executeStrings(autoReconnect, true, "GET", key);
                return res == null ? null : res.toString();
            }
            int kLen = writeArgString(0, key);
            int rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(true) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "GET");
                }
            }
            if (rc == 0) {
                return null;
            }
            return RdmaEngineNative.readString(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
        } finally {
            endCall();
        }
    }

    public byte[] getBytes(byte[] key) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return getBytesCore(key);
        }
        CommandListener.CommandContext ctx = listenerContext("GET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        byte[] res;
        try {
            res = getBytesCore(key);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private byte[] getBytesCore(byte[] key) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                Object res = javaBackend.executeBytes(autoReconnect, true, true, "GET".getBytes(StandardCharsets.US_ASCII), key);
                return (byte[]) res;
            }
            int kLen = writeArgBytes(0, key);
            int rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(true) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "GET");
                }
            }
            if (rc == 0) {
                return null;
            }
            return RdmaEngineNative.readBytes(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
        } finally {
            endCall();
        }
    }

    public String set(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public String setEx(String key, long seconds, String value) {
        if (seconds <= 0L) {
            throw new IllegalArgumentException("Expiry seconds must be > 0, got: " + seconds);
        }
        long pxMs;
        try {
            pxMs = Math.multiplyExact(seconds, 1000L);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Expiry seconds overflows milliseconds: " + seconds, e);
        }
        return setInternal(key, value, pxMs, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public String setPx(String key, long millis, String value) {
        if (millis <= 0L) {
            throw new IllegalArgumentException("Expiry millis must be > 0, got: " + millis);
        }
        return setInternal(key, value, millis, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public boolean setNx(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_NX);
    }

    public boolean setXx(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_XX);
    }

    public String setBytes(byte[] key, byte[] value) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return setBytesCore(key, value);
        }
        CommandListener.CommandContext ctx = listenerContext("SET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        String res;
        try {
            res = setBytesCore(key, value);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private String setBytesCore(byte[] key, byte[] value) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                Object res = javaBackend.executeBytes(autoReconnect, false, false, "SET".getBytes(StandardCharsets.US_ASCII), key,
                        value);
                return res == null ? null : res.toString();
            }
            int kLen = writeArgBytes(0L, key);
            int vLen = writeArgBytes((long) kLen, value);
            MemorySegment valSlice = argBuf.asSlice(kLen, vLen);
            int rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, 0L, RdmaEngineNative.SET_FLAG_NONE);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(false) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, 0L, RdmaEngineNative.SET_FLAG_NONE);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "SET");
                }
            }
            return rc == 1 ? "OK" : null;
        } finally {
            endCall();
        }
    }

    private boolean setInternal(String key, String value, long pxMs, int flags) {
        if (pxMs < 0L) {
            throw new IllegalArgumentException("Expiry millis must be >= 0, got: " + pxMs);
        }
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return setInternalCore(key, value, pxMs, flags);
        }
        CommandListener.CommandContext ctx = listenerContext("SET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        boolean res;
        try {
            res = setInternalCore(key, value, pxMs, flags);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private boolean setInternalCore(String key, String value, long pxMs, int flags) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                List<String> cmd = new ArrayList<>(6);
                cmd.add("SET");
                cmd.add(key);
                cmd.add(value);
                if (pxMs > 0) {
                    cmd.add("PX");
                    cmd.add(Long.toString(pxMs));
                }
                if (flags == RdmaEngineNative.SET_FLAG_NX) {
                    cmd.add("NX");
                } else if (flags == RdmaEngineNative.SET_FLAG_XX) {
                    cmd.add("XX");
                }
                Object res = javaBackend.executeStrings(autoReconnect, false, cmd.toArray(String[]::new));
                return res != null;
            }
            int kLen = writeArgString(0L, key);
            int vLen = writeArgString((long) kLen, value);
            MemorySegment valSlice = argBuf.asSlice(kLen, vLen);
            int rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, pxMs, flags);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(false) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, pxMs, flags);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "SET");
                }
            }
            return rc == 1;
        } finally {
            endCall();
        }
    }

    public long del(String key) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return delCore(key);
        }
        CommandListener.CommandContext ctx = listenerContext("DEL", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        long res;
        try {
            res = delCore(key);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private long delCore(String key) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                return ((Number) javaBackend.executeStrings(autoReconnect, false, "DEL", key)).longValue();
            }
            int kLen = writeArgString(0, key);
            int rc = RdmaEngineNative.cmdDel(engHandle, argBuf, kLen);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(false) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdDel(engHandle, argBuf, kLen);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "DEL");
                }
            }
            return rc;
        } finally {
            endCall();
        }
    }

    public long del(String... keys) {
        if (keys.length == 1) {
            return del(keys[0]);
        }
        String[] args = new String[keys.length + 1];
        args[0] = "DEL";
        System.arraycopy(keys, 0, args, 1, keys.length);
        return ((Number) execute(args)).longValue();
    }

    public long exists(String... keys) {
        String[] args = new String[keys.length + 1];
        args[0] = "EXISTS";
        System.arraycopy(keys, 0, args, 1, keys.length);
        return ((Number) execute(args)).longValue();
    }

    public long incr(String key) {
        return incrBy(key, 1L);
    }

    public long decr(String key) {
        return incrBy(key, -1L);
    }

    public long incrBy(String key, long delta) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return incrByCore(key, delta);
        }
        CommandListener.CommandContext ctx = listenerContext("INCRBY", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        long res;
        try {
            res = incrByCore(key, delta);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private long incrByCore(String key, long delta) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                return ((Number) javaBackend.executeStrings(autoReconnect, false, "INCRBY", key, Long.toString(delta))).longValue();
            }
            int kLen = writeArgString(0, key);
            int rc = RdmaEngineNative.cmdIncrBy(engHandle, argBuf, kLen, delta, outLong);
            if (rc != RdmaNative.OK) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(false) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdIncrBy(engHandle, argBuf, kLen, delta, outLong);
                        if (rc != RdmaNative.OK && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc != RdmaNative.OK) {
                    throw commandFailure(rc, "INCRBY");
                }
            }
            return outLong.get(ValueLayout.JAVA_LONG, 0);
        } finally {
            endCall();
        }
    }

    @SuppressWarnings("unchecked")
    public List<String> mget(String... keys) {
        String[] args = new String[keys.length + 1];
        args[0] = "MGET";
        System.arraycopy(keys, 0, args, 1, keys.length);
        return (List<String>) execute(args);
    }

    public String mset(Map<String, String> map) {
        String[] args = new String[1 + map.size() * 2];
        args[0] = "MSET";
        int idx = 1;
        for (Map.Entry<String, String> e : map.entrySet()) {
            args[idx++] = e.getKey();
            args[idx++] = e.getValue();
        }
        return (String) execute(args);
    }

    public boolean expire(String key, long seconds) {
        return ((Number) execute("EXPIRE", key, Long.toString(seconds))).longValue() == 1L;
    }

    public long ttl(String key) {
        return ((Number) execute("TTL", key)).longValue();
    }

    /*
     * ===================================================================== Hashes
     * =====================================================================
     */

    public long hset(String key, String field, String value) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return hsetCore(key, field, value);
        }
        CommandListener.CommandContext ctx = listenerContext("HSET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        long res;
        try {
            res = hsetCore(key, field, value);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private long hsetCore(String key, String field, String value) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                return ((Number) javaBackend.executeStrings(autoReconnect, false, "HSET", key, field, value)).longValue();
            }
            int kLen = writeArgString(0L, key);
            int fLen = writeArgString((long) kLen, field);
            long valOff = (long) kLen + (long) fLen;
            int vLen = writeArgString(valOff, value);
            MemorySegment fieldSlice = argBuf.asSlice(kLen, fLen);
            MemorySegment valSlice = argBuf.asSlice(valOff, vLen);
            int rc = RdmaEngineNative.cmdHset(engHandle, argBuf, kLen, fieldSlice, fLen, valSlice, vLen);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(false) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdHset(engHandle, argBuf, kLen, fieldSlice, fLen, valSlice, vLen);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "HSET");
                }
            }
            return rc;
        } finally {
            endCall();
        }
    }

    public String hget(String key, String field) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return hgetCore(key, field);
        }
        CommandListener.CommandContext ctx = listenerContext("HGET", false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        String res;
        try {
            res = hgetCore(key, field);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private String hgetCore(String key, String field) {
        beginCall();
        try {
            ensureConnected();
            if (javaBackend != null) {
                Object res = javaBackend.executeStrings(autoReconnect, true, "HGET", key, field);
                return res == null ? null : res.toString();
            }
            int kLen = writeArgString(0L, key);
            int fLen = writeArgString((long) kLen, field);
            MemorySegment fieldSlice = argBuf.asSlice(kLen, fLen);
            int rc = RdmaEngineNative.cmdHget(engHandle, argBuf, kLen, fieldSlice, fLen, outPtr, outLen);
            if (rc < 0) {
                if (rc != RdmaNative.SERVER_ERR) {
                    syncStateAfterError();
                    if (canRetryMidFlight(true) && !connectedCached) {
                        reconnect();
                        rc = RdmaEngineNative.cmdHget(engHandle, argBuf, kLen, fieldSlice, fLen, outPtr, outLen);
                        if (rc < 0 && rc != RdmaNative.SERVER_ERR) {
                            syncStateAfterError();
                        }
                    }
                }
                if (rc < 0) {
                    throw commandFailure(rc, "HGET");
                }
            }
            if (rc == 0) {
                return null;
            }
            return RdmaEngineNative.readString(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
        } finally {
            endCall();
        }
    }

    public long hdel(String key, String... fields) {
        String[] args = new String[fields.length + 2];
        args[0] = "HDEL";
        args[1] = key;
        System.arraycopy(fields, 0, args, 2, fields.length);
        return ((Number) execute(args)).longValue();
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> hgetAll(String key) {
        Object res = execute("HGETALL", key);
        if (res instanceof Map<?, ?> m) {
            Map<String, String> out = new LinkedHashMap<>(m.size());
            for (Map.Entry<?, ?> e : m.entrySet()) {
                out.put(String.valueOf(e.getKey()), e.getValue() == null ? null : String.valueOf(e.getValue()));
            }
            return out;
        }
        if (res instanceof List<?> list) {
            Map<String, String> out = new LinkedHashMap<>(list.size() / 2);
            for (int i = 0; i + 1 < list.size(); i += 2) {
                out.put(String.valueOf(list.get(i)), list.get(i + 1) == null ? null : String.valueOf(list.get(i + 1)));
            }
            return out;
        }
        return Map.of();
    }

    /*
     * ===================================================================== Lists
     * =====================================================================
     */

    public long lpush(String key, String... values) {
        return pushList("LPUSH", key, values);
    }

    public long rpush(String key, String... values) {
        return pushList("RPUSH", key, values);
    }

    private long pushList(String cmd, String key, String... values) {
        String[] args = new String[values.length + 2];
        args[0] = cmd;
        args[1] = key;
        System.arraycopy(values, 0, args, 2, values.length);
        return ((Number) execute(args)).longValue();
    }

    public String lpop(String key) {
        return (String) execute("LPOP", key);
    }

    public String rpop(String key) {
        return (String) execute("RPOP", key);
    }

    @SuppressWarnings("unchecked")
    public List<String> lrange(String key, long start, long stop) {
        return (List<String>) execute("LRANGE", key, Long.toString(start), Long.toString(stop));
    }

    /*
     * ===================================================================== Sets
     * =====================================================================
     */

    public long sadd(String key, String... members) {
        String[] args = new String[members.length + 2];
        args[0] = "SADD";
        args[1] = key;
        System.arraycopy(members, 0, args, 2, members.length);
        return ((Number) execute(args)).longValue();
    }

    public long srem(String key, String... members) {
        String[] args = new String[members.length + 2];
        args[0] = "SREM";
        args[1] = key;
        System.arraycopy(members, 0, args, 2, members.length);
        return ((Number) execute(args)).longValue();
    }

    @SuppressWarnings("unchecked")
    public Set<String> smembers(String key) {
        Object res = execute("SMEMBERS", key);
        if (res instanceof List<?> list) {
            Set<String> set = new LinkedHashSet<>(list.size());
            for (Object o : list) {
                set.add(o == null ? null : o.toString());
            }
            return set;
        }
        return Set.of();
    }

    public boolean sismember(String key, String member) {
        return ((Number) execute("SISMEMBER", key, member)).longValue() == 1L;
    }

    /*
     * ===================================================================== Sorted Sets
     * =====================================================================
     */

    public long zadd(String key, double score, String member) {
        return ((Number) execute("ZADD", key, Double.toString(score), member)).longValue();
    }

    public Double zscore(String key, String member) {
        Object res = execute("ZSCORE", key, member);
        return res == null ? null : parseDoubleVal(res);
    }

    @SuppressWarnings("unchecked")
    public List<String> zrange(String key, long start, long stop) {
        return (List<String>) execute("ZRANGE", key, Long.toString(start), Long.toString(stop));
    }

    public long zrem(String key, String... members) {
        String[] args = new String[members.length + 2];
        args[0] = "ZREM";
        args[1] = key;
        System.arraycopy(members, 0, args, 2, members.length);
        return ((Number) execute(args)).longValue();
    }

    /*
     * ===================================================================== Extended Keys, Strings, Hashes & Scans
     * =====================================================================
     */

    public String getDel(String key) {
        return (String) execute("GETDEL", key);
    }

    public String getEx(String key, long seconds) {
        Preconditions.isTrue(seconds > 0L, "seconds must be > 0");
        return (String) execute("GETEX", key, "EX", Long.toString(seconds));
    }

    public String getExPx(String key, long millis) {
        Preconditions.isTrue(millis > 0L, "millis must be > 0");
        return (String) execute("GETEX", key, "PX", Long.toString(millis));
    }

    public String getExPersist(String key) {
        return (String) execute("GETEX", key, "PERSIST");
    }

    public String setGet(String key, String value) {
        return (String) execute("SET", key, value, "GET");
    }

    public boolean copy(String source, String destination, boolean replace) {
        Object res = replace ? execute("COPY", source, destination, "REPLACE") : execute("COPY", source, destination);
        return ((Number) res).longValue() == 1L;
    }

    public long unlink(String... keys) {
        Preconditions.notEmpty(keys, "keys must not be empty");
        String[] args = new String[keys.length + 1];
        args[0] = "UNLINK";
        System.arraycopy(keys, 0, args, 1, keys.length);
        return ((Number) execute(args)).longValue();
    }

    public boolean persist(String key) {
        return ((Number) execute("PERSIST", key)).longValue() == 1L;
    }

    public boolean pexpire(String key, long millis) {
        return ((Number) execute("PEXPIRE", key, Long.toString(millis))).longValue() == 1L;
    }

    public long pttl(String key) {
        return ((Number) execute("PTTL", key)).longValue();
    }

    public record HScanResult(String cursor, Map<String, String> entries) {
    }

    public record ZScanEntry(String member, double score) {
    }

    public record ZScanResult(String cursor, List<ZScanEntry> entries) {
    }

    @SuppressWarnings("unchecked")
    public HScanResult hscan(String key, String cursor, String pattern, int count) {
        List<String> args = new ArrayList<>(7);
        args.add("HSCAN");
        args.add(key);
        args.add(cursor);
        if (pattern != null && !pattern.isEmpty()) {
            args.add("MATCH");
            args.add(pattern);
        }
        if (count > 0) {
            args.add("COUNT");
            args.add(Integer.toString(count));
        }
        List<Object> raw = (List<Object>) execute(args.toArray(String[]::new));
        String nextCursor = raw.get(0).toString();
        List<Object> flat = (List<Object>) raw.get(1);
        Map<String, String> map = new LinkedHashMap<>(flat.size() / 2);
        for (int i = 0; i + 1 < flat.size(); i += 2) {
            map.put(String.valueOf(flat.get(i)), flat.get(i + 1) == null ? null : String.valueOf(flat.get(i + 1)));
        }
        return new HScanResult(nextCursor, map);
    }

    @SuppressWarnings("unchecked")
    public ScanResult sscan(String key, String cursor, String pattern, int count) {
        List<String> args = new ArrayList<>(7);
        args.add("SSCAN");
        args.add(key);
        args.add(cursor);
        if (pattern != null && !pattern.isEmpty()) {
            args.add("MATCH");
            args.add(pattern);
        }
        if (count > 0) {
            args.add("COUNT");
            args.add(Integer.toString(count));
        }
        List<Object> raw = (List<Object>) execute(args.toArray(String[]::new));
        return new ScanResult(raw.get(0).toString(), (List<String>) raw.get(1));
    }

    @SuppressWarnings("unchecked")
    public ZScanResult zscan(String key, String cursor, String pattern, int count) {
        List<String> args = new ArrayList<>(7);
        args.add("ZSCAN");
        args.add(key);
        args.add(cursor);
        if (pattern != null && !pattern.isEmpty()) {
            args.add("MATCH");
            args.add(pattern);
        }
        if (count > 0) {
            args.add("COUNT");
            args.add(Integer.toString(count));
        }
        List<Object> raw = (List<Object>) execute(args.toArray(String[]::new));
        String nextCursor = raw.get(0).toString();
        List<Object> flat = (List<Object>) raw.get(1);
        List<ZScanEntry> entries = new ArrayList<>(flat.size() / 2);
        for (int i = 0; i + 1 < flat.size(); i += 2) {
            entries.add(new ZScanEntry(String.valueOf(flat.get(i)), parseDoubleVal(flat.get(i + 1))));
        }
        return new ZScanResult(nextCursor, entries);
    }

    @SuppressWarnings("unchecked")
    public List<Long> hexpire(String key, long seconds, String... fields) {
        Preconditions.notEmpty(fields, "fields must not be empty");
        String[] args = new String[5 + fields.length];
        args[0] = "HEXPIRE";
        args[1] = key;
        args[2] = Long.toString(seconds);
        args[3] = "FIELDS";
        args[4] = Integer.toString(fields.length);
        System.arraycopy(fields, 0, args, 5, fields.length);
        List<Object> raw = (List<Object>) execute(args);
        List<Long> out = new ArrayList<>(raw.size());
        for (Object o : raw) {
            out.add(((Number) o).longValue());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public List<Long> httl(String key, String... fields) {
        Preconditions.notEmpty(fields, "fields must not be empty");
        String[] args = new String[4 + fields.length];
        args[0] = "HTTL";
        args[1] = key;
        args[2] = "FIELDS";
        args[3] = Integer.toString(fields.length);
        System.arraycopy(fields, 0, args, 4, fields.length);
        List<Object> raw = (List<Object>) execute(args);
        List<Long> out = new ArrayList<>(raw.size());
        for (Object o : raw) {
            out.add(((Number) o).longValue());
        }
        return out;
    }

    static double parseDoubleVal(Object v) {
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        String s = v instanceof byte[] b ? new String(b, StandardCharsets.US_ASCII) : String.valueOf(v);
        if ("inf".equalsIgnoreCase(s) || "+inf".equalsIgnoreCase(s)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-inf".equalsIgnoreCase(s)) {
            return Double.NEGATIVE_INFINITY;
        }
        if ("nan".equalsIgnoreCase(s)) {
            return Double.NaN;
        }
        return Double.parseDouble(s);
    }

    /*
     * ===================================================================== Geo, HyperLogLog & Bitmaps
     * =====================================================================
     */

    public record GeoPoint(double longitude, double latitude) {
    }

    public enum GeoUnit {
        M("m"), KM("km"), MI("mi"), FT("ft");

        private final String wire;

        GeoUnit(String wire) {
            this.wire = wire;
        }

        public String wireName() {
            return wire;
        }
    }

    public long geoadd(String key, double longitude, double latitude, String member) {
        return ((Number) execute("GEOADD", key, Double.toString(longitude), Double.toString(latitude), member)).longValue();
    }

    @SuppressWarnings("unchecked")
    public List<GeoPoint> geopos(String key, String... members) {
        Preconditions.notEmpty(members, "members must not be empty");
        String[] args = new String[2 + members.length];
        args[0] = "GEOPOS";
        args[1] = key;
        System.arraycopy(members, 0, args, 2, members.length);
        List<Object> raw = (List<Object>) execute(args);
        List<GeoPoint> out = new ArrayList<>(raw.size());
        for (Object elem : raw) {
            if (elem instanceof List<?> coords && coords.size() >= 2 && coords.get(0) != null && coords.get(1) != null) {
                out.add(new GeoPoint(parseDoubleVal(coords.get(0)), parseDoubleVal(coords.get(1))));
            } else {
                out.add(null);
            }
        }
        return out;
    }

    public Double geodist(String key, String member1, String member2, GeoUnit unit) {
        Preconditions.notNull(unit, "unit must not be null");
        Object res = execute("GEODIST", key, member1, member2, unit.wireName());
        return res == null ? null : parseDoubleVal(res);
    }

    @SuppressWarnings("unchecked")
    public List<String> geosearch(String key, double longitude, double latitude, double radius, GeoUnit unit) {
        Preconditions.notNull(unit, "unit must not be null");
        return (List<String>) execute("GEOSEARCH", key, "FROMLONLAT", Double.toString(longitude),
                Double.toString(latitude), "BYRADIUS", Double.toString(radius), unit.wireName());
    }

    public boolean pfadd(String key, String... elements) {
        String[] args = new String[2 + elements.length];
        args[0] = "PFADD";
        args[1] = key;
        System.arraycopy(elements, 0, args, 2, elements.length);
        return ((Number) execute(args)).longValue() == 1L;
    }

    public long pfcount(String... keys) {
        Preconditions.notEmpty(keys, "keys must not be empty");
        String[] args = new String[1 + keys.length];
        args[0] = "PFCOUNT";
        System.arraycopy(keys, 0, args, 1, keys.length);
        return ((Number) execute(args)).longValue();
    }

    public String pfmerge(String destKey, String... sourceKeys) {
        String[] args = new String[2 + sourceKeys.length];
        args[0] = "PFMERGE";
        args[1] = destKey;
        System.arraycopy(sourceKeys, 0, args, 2, sourceKeys.length);
        return (String) execute(args);
    }

    public boolean setbit(String key, long offset, boolean value) {
        Preconditions.isTrue(offset >= 0L, "offset must be >= 0");
        return ((Number) execute("SETBIT", key, Long.toString(offset), value ? "1" : "0")).longValue() == 1L;
    }

    public boolean getbit(String key, long offset) {
        Preconditions.isTrue(offset >= 0L, "offset must be >= 0");
        return ((Number) execute("GETBIT", key, Long.toString(offset))).longValue() == 1L;
    }

    public long bitcount(String key) {
        return ((Number) execute("BITCOUNT", key)).longValue();
    }

    public long bitcount(String key, long start, long end) {
        return ((Number) execute("BITCOUNT", key, Long.toString(start), Long.toString(end))).longValue();
    }

    public long bitop(String operation, String destKey, String... srcKeys) {
        Preconditions.notEmpty(srcKeys, "srcKeys must not be empty");
        String[] args = new String[3 + srcKeys.length];
        args[0] = "BITOP";
        args[1] = operation;
        args[2] = destKey;
        System.arraycopy(srcKeys, 0, args, 3, srcKeys.length);
        return ((Number) execute(args)).longValue();
    }

    public long bitpos(String key, boolean bit) {
        return ((Number) execute("BITPOS", key, bit ? "1" : "0")).longValue();
    }

    /*
     * ===================================================================== Streams Consumer Groups, Functions & ACL
     * =====================================================================
     */

    public String xgroupCreate(String key, String group, String startId, boolean mkstream) {
        if (mkstream) {
            return (String) execute("XGROUP", "CREATE", key, group, startId, "MKSTREAM");
        }
        return (String) execute("XGROUP", "CREATE", key, group, startId);
    }

    public Object xreadgroup(String group, String consumer, String key, String id, int count) {
        if (count > 0) {
            return execute("XREADGROUP", "GROUP", group, consumer, "COUNT", Integer.toString(count), "STREAMS", key, id);
        }
        return execute("XREADGROUP", "GROUP", group, consumer, "STREAMS", key, id);
    }

    public long xack(String key, String group, String... ids) {
        Preconditions.notEmpty(ids, "ids must not be empty");
        String[] args = new String[3 + ids.length];
        args[0] = "XACK";
        args[1] = key;
        args[2] = group;
        System.arraycopy(ids, 0, args, 3, ids.length);
        return ((Number) execute(args)).longValue();
    }

    public Object xpending(String key, String group) {
        return execute("XPENDING", key, group);
    }

    public Object xautoclaim(String key, String group, String consumer, long minIdleTimeMs, String startId, int count) {
        if (count > 0) {
            return execute("XAUTOCLAIM", key, group, consumer, Long.toString(minIdleTimeMs), startId, "COUNT",
                    Integer.toString(count));
        }
        return execute("XAUTOCLAIM", key, group, consumer, Long.toString(minIdleTimeMs), startId);
    }

    public String scriptLoad(String script) {
        return (String) execute("SCRIPT", "LOAD", script);
    }

    public String functionLoad(String code, boolean replace) {
        return replace ? (String) execute("FUNCTION", "LOAD", "REPLACE", code) : (String) execute("FUNCTION", "LOAD", code);
    }

    public String functionDelete(String libraryName) {
        return (String) execute("FUNCTION", "DELETE", libraryName);
    }

    public Object functionList() {
        return execute("FUNCTION", "LIST");
    }

    public Object fcall(String function, List<String> keys, List<String> fnArgs) {
        return execFuncCall("FCALL", function, keys, fnArgs);
    }

    public Object fcallRo(String function, List<String> keys, List<String> fnArgs) {
        return execFuncCall("FCALL_RO", function, keys, fnArgs);
    }

    private Object execFuncCall(String cmd, String function, List<String> keys, List<String> fnArgs) {
        int nKeys = keys == null ? 0 : keys.size();
        int nArgs = fnArgs == null ? 0 : fnArgs.size();
        String[] args = new String[3 + nKeys + nArgs];
        args[0] = cmd;
        args[1] = function;
        args[2] = Integer.toString(nKeys);
        int idx = 3;
        if (keys != null) {
            for (String k : keys) {
                args[idx++] = k;
            }
        }
        if (fnArgs != null) {
            for (String a : fnArgs) {
                args[idx++] = a;
            }
        }
        return execute(args);
    }

    public String aclWhoami() {
        return (String) execute("ACL", "WHOAMI");
    }

    @SuppressWarnings("unchecked")
    public List<String> aclList() {
        return (List<String>) execute("ACL", "LIST");
    }

    /*
     * ===================================================================== Streams, Scripting (Lua), and SCAN
     * =====================================================================
     */

    public String xadd(String key, String id, Map<String, String> fields) {
        String[] args = new String[3 + fields.size() * 2];
        args[0] = "XADD";
        args[1] = key;
        args[2] = id;
        int idx = 3;
        for (Map.Entry<String, String> e : fields.entrySet()) {
            args[idx++] = e.getKey();
            args[idx++] = e.getValue();
        }
        return (String) execute(args);
    }

    public Object xread(String key, String lastId, int count) {
        return execute("XREAD", "COUNT", Integer.toString(count), "STREAMS", key, lastId);
    }

    public Object eval(String script, List<String> keys, List<String> scriptArgs) {
        int nKeys = keys == null ? 0 : keys.size();
        int nArgs = scriptArgs == null ? 0 : scriptArgs.size();
        String[] args = new String[3 + nKeys + nArgs];
        args[0] = "EVAL";
        args[1] = script;
        args[2] = Integer.toString(nKeys);
        int idx = 3;
        if (keys != null) {
            for (String k : keys) {
                args[idx++] = k;
            }
        }
        if (scriptArgs != null) {
            for (String a : scriptArgs) {
                args[idx++] = a;
            }
        }
        return execute(args);
    }

    public Object evalsha(String sha1, List<String> keys, List<String> scriptArgs) {
        int nKeys = keys == null ? 0 : keys.size();
        int nArgs = scriptArgs == null ? 0 : scriptArgs.size();
        String[] args = new String[3 + nKeys + nArgs];
        args[0] = "EVALSHA";
        args[1] = sha1;
        args[2] = Integer.toString(nKeys);
        int idx = 3;
        if (keys != null) {
            for (String k : keys) {
                args[idx++] = k;
            }
        }
        if (scriptArgs != null) {
            for (String a : scriptArgs) {
                args[idx++] = a;
            }
        }
        return execute(args);
    }

    public record ScanResult(String cursor, List<String> keys) {
    }

    @SuppressWarnings("unchecked")
    public ScanResult scan(String cursor, String pattern, int count) {
        List<String> args = new ArrayList<>(6);
        args.add("SCAN");
        args.add(cursor);
        if (pattern != null && !pattern.isEmpty()) {
            args.add("MATCH");
            args.add(pattern);
        }
        if (count > 0) {
            args.add("COUNT");
            args.add(Integer.toString(count));
        }
        List<Object> raw = (List<Object>) execute(args.toArray(new String[0]));
        String nextCursor = raw.get(0).toString();
        List<String> keys = (List<String>) raw.get(1);
        return new ScanResult(nextCursor, keys);
    }

    /*
     * ===================================================================== Transactions & Connection Handshake
     * =====================================================================
     */

    public String multi() {
        return (String) execute("MULTI");
    }

    @SuppressWarnings("unchecked")
    public List<Object> exec() {
        return (List<Object>) execute("EXEC");
    }

    public String discard() {
        return (String) execute("DISCARD");
    }

    public String auth(String password) {
        return (String) execute("AUTH", password);
    }

    public String auth(String username, String password) {
        return (String) execute("AUTH", username, password);
    }

    public String select(int db) {
        return (String) execute("SELECT", Integer.toString(db));
    }

    public Object hello(int protoVersion) {
        return execute("HELLO", Integer.toString(protoVersion));
    }

    /*
     * ===================================================================== Generic Zero-Copy Command Execution (Supports ALL
     * Valkey Commands) =====================================================================
     */

    public Object execute(String... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return executeCore(args);
        }
        String cmdUpper = args[0] != null ? args[0].toUpperCase(Locale.ROOT) : "";
        CommandListener.CommandContext ctx = listenerContext(cmdUpper, false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        Object res;
        try {
            res = executeCore(args);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private Object executeCore(String... args) {
        beginCall();
        try {
            String cmd0 = args[0];
            ensureConnectedForCommand(cmd0);
            boolean wasInTx = maybeInTx && inTransactionOrWatchUnsafe();
            if (javaBackend != null) {
                String cmdUpper = cmd0 != null ? cmd0.toUpperCase(Locale.ROOT) : "";
                boolean idempotent = !wasInTx && isSafeIdempotentCommand(cmdUpper);
                return javaBackend.executeStrings(autoReconnect, idempotent, args);
            }
            ensureArgvCapacity(args.length);

            MemorySegment startBuf = argBuf;
            long offset = 0L;
            for (int i = 0; i < args.length; i++) {
                int len = writeArgString(offset, args[i]);
                argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
                argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
                offset += len;
            }
            if (argBuf != startBuf) {
                long fixOff = 0L;
                for (int i = 0; i < args.length; i++) {
                    int len = argvLens.getAtIndex(ValueLayout.JAVA_INT, i);
                    argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(fixOff, len));
                    fixOff += len;
                }
            }

            int rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                String cmdUpper = cmd0 != null ? cmd0.toUpperCase(Locale.ROOT) : "";
                boolean isTxEnd = "EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper);
                boolean idempotent = !wasInTx && isSafeIdempotentCommand(cmdUpper);
                if (!wasInTx && !isTxEnd && canRetryMidFlight(idempotent) && !connectedCached) {
                    reconnect();
                    rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
                    if (rc != RdmaNative.OK) {
                        syncStateAfterError();
                    }
                }
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("Command failed: " + RdmaEngineNative.engineLastError(engHandle));
                }
            }
            if (maybeInTx || cmdMayEnterTx(cmd0)) {
                maybeInTx = inTransactionOrWatchUnsafe();
            }
            return RdmaEngineNative.decodeReply(replySlot, 0L, false);
        } finally {
            endCall();
        }
    }

    public Object executeRaw(byte[]... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return executeRawCore(args);
        }
        String cmdUpper = args[0] != null ? new String(args[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT) : "";
        CommandListener.CommandContext ctx = listenerContext(cmdUpper, false, 1);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        Object res;
        try {
            res = executeRawCore(args);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private Object executeRawCore(byte[]... args) {
        beginCall();
        try {
            byte[] cmd0 = args[0];
            if (!closed && connectedCached && javaBackend == null) {
                // fast path: already connected
            } else {
                String cmdStr = cmd0 != null ? new String(cmd0, StandardCharsets.US_ASCII) : "";
                ensureConnectedSlow(cmdStr);
            }
            boolean wasInTx = maybeInTx && inTransactionOrWatchUnsafe();
            if (javaBackend != null) {
                String cmdUpper = cmd0 != null ? new String(cmd0, StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT) : "";
                boolean idempotent = !wasInTx && isSafeIdempotentCommand(cmdUpper);
                return javaBackend.executeBytes(autoReconnect, idempotent, true, args);
            }
            ensureArgvCapacity(args.length);

            MemorySegment startBuf = argBuf;
            long offset = 0L;
            for (int i = 0; i < args.length; i++) {
                int len = writeArgBytes(offset, args[i]);
                argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
                argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
                offset += len;
            }
            if (argBuf != startBuf) {
                long fixOff = 0L;
                for (int i = 0; i < args.length; i++) {
                    int len = argvLens.getAtIndex(ValueLayout.JAVA_INT, i);
                    argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(fixOff, len));
                    fixOff += len;
                }
            }

            int rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                String cmdUpper = cmd0 != null ? new String(cmd0, StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT) : "";
                boolean isTxEnd = "EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper);
                boolean idempotent = !wasInTx && isSafeIdempotentCommand(cmdUpper);
                if (!wasInTx && !isTxEnd && canRetryMidFlight(idempotent) && !connectedCached) {
                    reconnect();
                    rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
                    if (rc != RdmaNative.OK) {
                        syncStateAfterError();
                    }
                }
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("Command failed: " + RdmaEngineNative.engineLastError(engHandle));
                }
            }
            if (maybeInTx || cmdBytesMayEnterTx(cmd0)) {
                maybeInTx = inTransactionOrWatchUnsafe();
            }
            return RdmaEngineNative.decodeReply(replySlot, 0L, true);
        } finally {
            endCall();
        }
    }

    /*
     * ===================================================================== C-Side Zero-Copy Pipelined Batching
     * =====================================================================
     */

    public ValkeyRdmaBatch batch() {
        beginCall();
        try {
            long gen = ++batchGeneration;
            if (javaBackend != null) {
                javaBackend.batchReset();
                ensureConnected();
                batchDirty = true;
                return new ValkeyRdmaBatch(this, gen);
            }
            if (engHandle != null && !engHandle.equals(MemorySegment.NULL)) {
                RdmaEngineNative.batchReset(engHandle);
                connectedCached = RdmaEngineNative.engineIsConnected(engHandle);
            }
            ensureConnected();
            batchDirty = true;
            return new ValkeyRdmaBatch(this, gen);
        } finally {
            endCall();
        }
    }

    /** Discard any abandoned queued batch commands and invalidate active batch builders (LC-4). */
    void batchResetQuietly() {
        if (!tryBeginCall()) {
            return;
        }
        try {
            batchGeneration++;
            batchDirty = false;
            if (javaBackend != null) {
                javaBackend.batchReset();
            } else if (engHandle != null && !engHandle.equals(MemorySegment.NULL)) {
                RdmaEngineNative.batchReset(engHandle);
                connectedCached = RdmaEngineNative.engineIsConnected(engHandle);
            }
        } catch (RuntimeException ignored) {
            // Best-effort cleanup on abandoned batch or pool release.
        } finally {
            endCall();
        }
    }

    void assertBatchGeneration(long gen) {
        if (gen != batchGeneration) {
            throw new RdmaException("ValkeyRdmaBatch is no longer active (superseded by a newer batch or already executed)");
        }
    }

    /**
     * Execute {@code count} pipelined PINGs inside ONE single C FFM call (zero Java allocations).
     */
    public int pingBurst(int count) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return pingBurstCore(count);
        }
        CommandListener.CommandContext ctx = listenerContext("PING", true, count);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        int res;
        try {
            res = pingBurstCore(count);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private int pingBurstCore(int count) {
        beginCall();
        try {
            batchGeneration++;
            batchDirty = false;
            ensureConnected();
            if (javaBackend != null) {
                return javaBackend.pingBurst(count, autoReconnect);
            }
            int rc = RdmaEngineNative.batchPingExec(engHandle, count);
            if (rc < 0) {
                syncStateAfterError();
                if (canRetryMidFlight(true) && !connectedCached) {
                    reconnect();
                    rc = RdmaEngineNative.batchPingExec(engHandle, count);
                    if (rc < 0) {
                        syncStateAfterError();
                    }
                }
                if (rc < 0) {
                    throw new RdmaException("pingBurst failed: " + RdmaEngineNative.engineLastError(engHandle));
                }
            }
            return rc;
        } finally {
            endCall();
        }
    }

    void batchAddPing() {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.batchAdd("PING");
                return;
            }
            int rc = RdmaEngineNative.batchAddPing(engHandle);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAddPing failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    void batchAddStringCommand(String... args) {
        beginCall();
        try {
            if (args.length > 0 && cmdMayEnterTx(args[0])) {
                maybeInTx = true;
            }
            if (javaBackend != null) {
                javaBackend.batchAdd(args);
                return;
            }
            ensureArgvCapacity(args.length);
            MemorySegment startBuf = argBuf;
            long offset = 0L;
            for (int i = 0; i < args.length; i++) {
                int len = writeArgString(offset, args[i]);
                argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
                argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
                offset += len;
            }
            if (argBuf != startBuf) {
                long fixOff = 0L;
                for (int i = 0; i < args.length; i++) {
                    int len = argvLens.getAtIndex(ValueLayout.JAVA_INT, i);
                    argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(fixOff, len));
                    fixOff += len;
                }
            }
            int rc = RdmaEngineNative.batchAdd(engHandle, args.length, argvPtrs, argvLens);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAdd failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    void batchAddGet(String key) {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.batchAdd("GET", key);
                return;
            }
            int kLen = writeArgString(0, key);
            int rc = RdmaEngineNative.batchAddGet(engHandle, argBuf, kLen);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAddGet failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    private static final byte[] CMD_GET_BYTES = "GET".getBytes(StandardCharsets.US_ASCII);

    private static final byte[] CMD_SET_BYTES = "SET".getBytes(StandardCharsets.US_ASCII);

    void batchAddGetBytes(byte[] key) {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.batchAddRaw(CMD_GET_BYTES, key);
                return;
            }
            int kLen = writeArgBytes(0, key);
            int rc = RdmaEngineNative.batchAddGet(engHandle, argBuf, kLen);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAddGet failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    void batchAddSet(String key, String value) {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.batchAdd("SET", key, value);
                return;
            }
            int kLen = writeArgString(0L, key);
            int vLen = writeArgString((long) kLen, value);
            int rc = RdmaEngineNative.batchAddSet(engHandle, argBuf, kLen, argBuf.asSlice(kLen, vLen), vLen);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAddSet failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    void batchAddSetBytes(byte[] key, byte[] value) {
        beginCall();
        try {
            if (javaBackend != null) {
                javaBackend.batchAddRaw(CMD_SET_BYTES, key, value);
                return;
            }
            int kLen = writeArgBytes(0L, key);
            int vLen = writeArgBytes((long) kLen, value);
            int rc = RdmaEngineNative.batchAddSet(engHandle, argBuf, kLen, argBuf.asSlice(kLen, vLen), vLen);
            if (rc != RdmaNative.OK) {
                syncStateAfterError();
                throw new RdmaException("batchAddSet failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
        } finally {
            endCall();
        }
    }

    List<Object> batchExec(int expectedCount, long gen, boolean rawBytes) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return batchExecCore(expectedCount, gen, rawBytes);
        }
        CommandListener.CommandContext ctx = listenerContext("BATCH", true, expectedCount);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        List<Object> res;
        try {
            res = batchExecCore(expectedCount, gen, rawBytes);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private List<Object> batchExecCore(int expectedCount, long gen, boolean rawBytes) {
        beginCall();
        try {
            assertBatchGeneration(gen);
            batchGeneration++;
            batchDirty = false;
            if (expectedCount == 0) {
                return List.of();
            }
            if (javaBackend != null) {
                List<Object> results = javaBackend.batchExec(false, rawBytes);
                if (results.size() != expectedCount) {
                    throw new RdmaException(
                            "batchExec reply count mismatch: expected " + expectedCount + ", got " + results.size());
                }
                return results;
            }
            if (expectedCount > batchReplyCap) {
                batchReplyCap = Math.max(expectedCount, batchReplyCap * 2);
                batchReplyBuf = scratchArena.allocate(RdmaEngineNative.REPLY_SIZE * batchReplyCap);
            }
            int count = RdmaEngineNative.batchExec(engHandle, batchReplyBuf, expectedCount);
            if (maybeInTx) {
                maybeInTx = inTransactionOrWatchUnsafe();
            }
            if (count < 0) {
                syncStateAfterError();
                throw new RdmaException("batchExec failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
            if (count != expectedCount) {
                throw new RdmaException("batchExec reply count mismatch: expected " + expectedCount + ", got " + count);
            }
            List<Object> results = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                // CB-4: Return per-command server errors as ValkeyCommandException values so sibling results aren't hidden.
                results.add(RdmaEngineNative.decodeReply(batchReplyBuf, i * RdmaEngineNative.REPLY_SIZE, rawBytes, false));
            }
            return results;
        } finally {
            endCall();
        }
    }

    int batchExecAndDiscard(int expectedCount, long gen) {
        CommandListener listener = options.getCommandListener();
        if (listener == null) {
            return batchExecAndDiscardCore(expectedCount, gen);
        }
        CommandListener.CommandContext ctx = listenerContext("BATCH", true, expectedCount);
        Object token = safeOnStart(listener, ctx);
        long t0 = System.nanoTime();
        int res;
        try {
            res = batchExecAndDiscardCore(expectedCount, gen);
        } catch (Throwable err) {
            safeOnError(listener, ctx, token, t0, err);
            throw err;
        }
        safeOnSuccess(listener, ctx, token, t0);
        return res;
    }

    private int batchExecAndDiscardCore(int expectedCount, long gen) {
        beginCall();
        try {
            assertBatchGeneration(gen);
            batchGeneration++;
            batchDirty = false;
            if (expectedCount == 0) {
                return 0;
            }
            if (javaBackend != null) {
                int count = javaBackend.batchExecAndDiscard();
                if (count != expectedCount) {
                    throw new RdmaException(
                            "batchExec reply count mismatch: expected " + expectedCount + ", got " + count);
                }
                return count;
            }
            int count = RdmaEngineNative.batchExec(engHandle, MemorySegment.NULL, 0);
            if (maybeInTx) {
                maybeInTx = inTransactionOrWatchUnsafe();
            }
            if (count < 0) {
                syncStateAfterError();
                throw new RdmaException("batchExec failed: " + RdmaEngineNative.engineLastError(engHandle));
            }
            if (count != expectedCount) {
                throw new RdmaException("batchExec reply count mismatch: expected " + expectedCount + ", got " + count);
            }
            return count;
        } finally {
            endCall();
        }
    }

    /*
     * ===================================================================== Off-Heap Scratch Helpers
     * =====================================================================
     */

    static final long MAX_ARG_BUF_BYTES = 512L * 1024L * 1024L;

    private static final int ASCII_BULK_COPY_THRESHOLD = 64;

    private int writeArgString(long offset, String s) {
        int len = s.length();
        if (len == 0) {
            return 0;
        }
        if (len <= ASCII_BULK_COPY_THRESHOLD) {
            // PF-7: Single-pass zero-allocation fast path for short ASCII keys/args.
            ensureArgBufCapacity(offset + len);
            for (int i = 0; i < len; i++) {
                char ch = s.charAt(i);
                if (ch >= 0x80) {
                    byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
                    ensureArgBufCapacity(offset + bytes.length);
                    MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
                    return bytes.length;
                }
                argBuf.set(ValueLayout.JAVA_BYTE, offset + i, (byte) ch);
            }
            return len;
        }
        if (RdmaRespCodec.isAscii(s)) {
            // PF-7: Bulk-copy larger ASCII payloads via ISO_8859_1 (intrinsic arraycopy on compact strings) + memcpy.
            byte[] bytes = s.getBytes(StandardCharsets.ISO_8859_1);
            ensureArgBufCapacity(offset + bytes.length);
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
            return bytes.length;
        }
        // SE-1: always copy and return the exact UTF-8 byte length produced by getBytes()
        // so unpaired surrogates ('?') never cause stale off-heap bytes to be sent.
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        ensureArgBufCapacity(offset + bytes.length);
        MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
        return bytes.length;
    }

    private int writeArgBytes(long offset, byte[] bytes) {
        ensureArgBufCapacity(offset + bytes.length);
        if (bytes.length > 0) {
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
        }
        return bytes.length;
    }

    private void ensureArgBufCapacity(long needed) {
        if (needed < 0L || needed > MAX_ARG_BUF_BYTES) {
            throw new IllegalArgumentException(
                    "Command arguments exceed maximum allowed buffer size (" + MAX_ARG_BUF_BYTES + " bytes)");
        }
        if (argBuf.byteSize() < needed) {
            long doubled = argBuf.byteSize() > (MAX_ARG_BUF_BYTES / 2L) ? MAX_ARG_BUF_BYTES : argBuf.byteSize() * 2L;
            long ncap = Math.max(needed, doubled);
            MemorySegment grown = scratchArena.allocate(ncap);
            MemorySegment.copy(argBuf, 0, grown, 0, argBuf.byteSize());
            argBuf = grown;
        }
    }

    private void ensureArgvCapacity(int argc) {
        if (argvLens.byteSize() / 4 < argc) {
            int ncap = Math.max(argc, (int) (argvLens.byteSize() / 4) * 2);
            argvPtrs = scratchArena.allocate(ValueLayout.ADDRESS, ncap);
            argvLens = scratchArena.allocate(ValueLayout.JAVA_INT, ncap);
        }
    }

    private void beginCall() {
        for (;;) {
            int s = lifecycleState;
            if (s < 0) {
                throw new RdmaException("ValkeyRdmaConnection is closed");
            }
            if (LIFECYCLE_STATE.compareAndSet(this, s, s + 1)) {
                return;
            }
        }
    }

    private boolean tryBeginCall() {
        for (;;) {
            int s = lifecycleState;
            if (s < 0) {
                return false;
            }
            if (LIFECYCLE_STATE.compareAndSet(this, s, s + 1)) {
                return true;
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
        synchronized (lifecycleLock) {
            if (destroyed) {
                return;
            }
            destroyed = true;
        }
        destroyResources();
    }

    private void destroyResources() {
        if (javaBackend != null) {
            javaBackend.close();
        }
        MemorySegment h = this.engHandle;
        this.engHandle = null;
        if (h != null) {
            RdmaEngineNative.engineClose(h);
        }
        if (scratchArena != null) {
            scratchArena.close();
        }
    }

    @Override
    public void close() {
        // PL-2: Closing a pooled lease returns it to the pool once instead of destroying it and leaking the permit.
        if (owningPool != null) {
            owningPool.release(this);
            return;
        }
        int prev = (int) LIFECYCLE_STATE.getAndBitwiseOr(this, LIFECYCLE_CLOSING);
        if (prev < 0) {
            return;
        }
        closed = true;
        if (prev == 0) {
            finalizeDestroy();
        } else {
            /*
             * Interrupt while holding lifecycleLock so finalizeDestroy() cannot
             * free engHandle or close javaBackend concurrently.
             */
            synchronized (lifecycleLock) {
                if (!destroyed) {
                    if (this.engHandle != null) {
                        RdmaEngineNative.engineInterrupt(this.engHandle);
                    }
                    if (this.javaBackend != null) {
                        this.javaBackend.interrupt();
                    }
                }
            }
        }
    }

}
