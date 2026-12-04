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

    private final Arena scratchArena;

    private final JavaTcpRespBackend javaBackend;

    private MemorySegment engHandle;

    /** Reusable off-heap scratch segments (zero per-call allocation). */
    private MemorySegment argBuf;

    private MemorySegment argvPtrs;

    private MemorySegment argvLens;

    private final MemorySegment outPtr;

    private final MemorySegment outLen;

    private final MemorySegment outLong;

    private final MemorySegment replySlot;

    private MemorySegment batchReplyBuf;

    private int batchReplyCap;

    private volatile boolean closed;

    private volatile boolean autoReconnect = true;

    ValkeyRdmaConnection(String host, int port, RdmaConnectionOptions options) {
        Preconditions.notEmpty(host, "Host must not be empty");
        Preconditions.notNull(options, "Options must not be null");
        this.host = host;
        this.port = port;
        this.options = options;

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
            this.scratchArena = Arena.ofShared();
            this.argBuf = scratchArena.allocate(64 * 1024);
            this.argvPtrs = scratchArena.allocate(ValueLayout.ADDRESS, 64);
            this.argvLens = scratchArena.allocate(ValueLayout.JAVA_INT, 64);
            this.outPtr = scratchArena.allocate(ValueLayout.ADDRESS);
            this.outLen = scratchArena.allocate(ValueLayout.JAVA_INT);
            this.outLong = scratchArena.allocate(ValueLayout.JAVA_LONG);
            this.replySlot = scratchArena.allocate(RdmaEngineNative.REPLY_SIZE);
            this.batchReplyCap = 256;
            this.batchReplyBuf = scratchArena.allocate(RdmaEngineNative.REPLY_SIZE * batchReplyCap);
            this.engHandle = RdmaEngineNative.engineConnect(host, port, options);
        }
        /* Replay configured initial session state (AUTH -> HELLO 3 -> SELECT -> CLIENT SETNAME). */
        try {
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
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    public record Metrics(long txBytes, long rxBytes, long txOps, long rxWraps, long cqErrors, long commandsTotal,
            long commandsFailed, long reconnects, long retries, RdmaConnectionOptions.Transport activeTransport) {
    }

    public boolean isOpen() {
        if (javaBackend != null) {
            return !closed && javaBackend.isOpen();
        }
        return !closed && engHandle != null && RdmaEngineNative.engineIsConnected(engHandle);
    }

    public RdmaConnectionOptions.Transport activeTransport() {
        ensureOpen();
        if (javaBackend != null) {
            return javaBackend.activeTransport();
        }
        return RdmaConnectionOptions.Transport.fromCode(RdmaEngineNative.engineTransport(engHandle));
    }

    public boolean inTransaction() {
        if (javaBackend != null) {
            return !closed && javaBackend.inTransaction();
        }
        return !closed && engHandle != null && RdmaEngineNative.engineInTransaction(engHandle);
    }

    public boolean hasWatch() {
        if (javaBackend != null) {
            return !closed && javaBackend.hasWatch();
        }
        return !closed && engHandle != null && RdmaEngineNative.engineHasWatch(engHandle);
    }

    private boolean inTransactionOrWatch() {
        return inTransaction() || hasWatch();
    }

    public Metrics metrics() {
        ensureOpen();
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
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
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
        if (closed) {
            throw new RdmaException("Connection is closed");
        }
        if (javaBackend != null) {
            javaBackend.reconnect();
            return;
        }
        if (this.engHandle == null) {
            this.engHandle = RdmaEngineNative.engineConnect(host, port, options);
            return;
        }
        RdmaEngineNative.engineReconnect(this.engHandle);
    }

    private boolean canRetryMidFlight(boolean idempotent) {
        if (!autoReconnect || inTransactionOrWatch()) {
            return false;
        }
        return switch (options.getRetryPolicy()) {
            case NONE -> false;
            case SAFE_ONLY -> idempotent;
            case ALWAYS -> true;
        };
    }

    private void ensureConnected() {
        ensureConnectedForCommand(null);
    }

    private void ensureConnectedForCommand(String cmdUpper) {
        if (closed) {
            throw new RdmaException("ValkeyRdmaConnection is closed");
        }
        boolean connected = (javaBackend != null) ? javaBackend.isOpen()
                : (engHandle != null && RdmaEngineNative.engineIsConnected(engHandle));
        if (connected) {
            return;
        }
        if (inTransactionOrWatch()) {
            if ("EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper)) {
                if (javaBackend != null) {
                    javaBackend.clearTxState();
                } else if (engHandle != null) {
                    RdmaEngineNative.engineClearTxState(engHandle);
                }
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

    /** Package-private native handle accessor for C Pub/Sub and Batch helpers. */
    MemorySegment nativeHandle() {
        ensureOpen();
        return engHandle;
    }

    /*
     * ===================================================================== Strings & Keys
     * =====================================================================
     */

    public String ping() {
        ensureConnected();
        if (javaBackend != null) {
            Object res = javaBackend.executeStrings(autoReconnect, true, "PING");
            return res != null ? res.toString() : "PONG";
        }
        int rc = RdmaEngineNative.cmdPing(engHandle);
        if (rc != RdmaNative.OK && canRetryMidFlight(true) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdPing(engHandle);
        }
        if (rc != RdmaNative.OK) {
            throw new RdmaException("PING failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return "PONG";
    }

    public String echo(String message) {
        return (String) execute("ECHO", message);
    }

    public String get(String key) {
        ensureConnected();
        if (javaBackend != null) {
            Object res = javaBackend.executeStrings(autoReconnect, true, "GET", key);
            return res == null ? null : res.toString();
        }
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
        if (rc < 0 && canRetryMidFlight(true) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
        }
        if (rc < 0) {
            throw new RdmaException("GET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        if (rc == 0) {
            return null;
        }
        return RdmaEngineNative.readString(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
    }

    public byte[] getBytes(byte[] key) {
        ensureConnected();
        if (javaBackend != null) {
            Object res = javaBackend.executeBytes(autoReconnect, true, true, "GET".getBytes(StandardCharsets.US_ASCII), key);
            return (byte[]) res;
        }
        int kLen = writeArgBytes(0, key);
        int rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
        if (rc < 0 && canRetryMidFlight(true) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdGet(engHandle, argBuf, kLen, outPtr, outLen);
        }
        if (rc < 0) {
            throw new RdmaException("GET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        if (rc == 0) {
            return null;
        }
        return RdmaEngineNative.readBytes(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
    }

    public String set(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public String setEx(String key, long seconds, String value) {
        return setInternal(key, value, seconds * 1000L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public String setPx(String key, long millis, String value) {
        return setInternal(key, value, millis, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public boolean setNx(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_NX);
    }

    public boolean setXx(String key, String value) {
        return setInternal(key, value, 0L, RdmaEngineNative.SET_FLAG_XX);
    }

    public String setBytes(byte[] key, byte[] value) {
        ensureConnected();
        if (javaBackend != null) {
            Object res = javaBackend.executeBytes(autoReconnect, false, false, "SET".getBytes(StandardCharsets.US_ASCII), key,
                    value);
            return res == null ? null : res.toString();
        }
        int kLen = writeArgBytes(0, key);
        int vLen = writeArgBytes(kLen, value);
        MemorySegment valSlice = argBuf.asSlice(kLen, vLen);
        int rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, 0L, RdmaEngineNative.SET_FLAG_NONE);
        if (rc < 0 && canRetryMidFlight(false) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, 0L, RdmaEngineNative.SET_FLAG_NONE);
        }
        if (rc < 0) {
            throw new RdmaException("SET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return rc == 1 ? "OK" : null;
    }

    private boolean setInternal(String key, String value, long pxMs, int flags) {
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
        int kLen = writeArgString(0, key);
        int vLen = writeArgString(kLen, value);
        MemorySegment valSlice = argBuf.asSlice(kLen, vLen);
        int rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, pxMs, flags);
        if (rc < 0 && canRetryMidFlight(false) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdSet(engHandle, argBuf, kLen, valSlice, vLen, pxMs, flags);
        }
        if (rc < 0) {
            throw new RdmaException("SET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return rc == 1;
    }

    public long del(String key) {
        ensureConnected();
        if (javaBackend != null) {
            return ((Number) javaBackend.executeStrings(autoReconnect, false, "DEL", key)).longValue();
        }
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.cmdDel(engHandle, argBuf, kLen);
        if (rc < 0 && canRetryMidFlight(false) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdDel(engHandle, argBuf, kLen);
        }
        if (rc < 0) {
            throw new RdmaException("DEL failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return rc;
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
        ensureConnected();
        if (javaBackend != null) {
            return ((Number) javaBackend.executeStrings(autoReconnect, false, "INCRBY", key, Long.toString(delta))).longValue();
        }
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.cmdIncrBy(engHandle, argBuf, kLen, delta, outLong);
        if (rc != RdmaNative.OK && canRetryMidFlight(false) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdIncrBy(engHandle, argBuf, kLen, delta, outLong);
        }
        if (rc != RdmaNative.OK) {
            throw new RdmaException("INCRBY failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return outLong.get(ValueLayout.JAVA_LONG, 0);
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
        ensureConnected();
        if (javaBackend != null) {
            return ((Number) javaBackend.executeStrings(autoReconnect, false, "HSET", key, field, value)).longValue();
        }
        int kLen = writeArgString(0, key);
        int fLen = writeArgString(kLen, field);
        int vLen = writeArgString(kLen + fLen, value);
        MemorySegment fieldSlice = argBuf.asSlice(kLen, fLen);
        MemorySegment valSlice = argBuf.asSlice(kLen + fLen, vLen);
        int rc = RdmaEngineNative.cmdHset(engHandle, argBuf, kLen, fieldSlice, fLen, valSlice, vLen);
        if (rc < 0 && canRetryMidFlight(false) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdHset(engHandle, argBuf, kLen, fieldSlice, fLen, valSlice, vLen);
        }
        if (rc < 0) {
            throw new RdmaException("HSET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return rc;
    }

    public String hget(String key, String field) {
        ensureConnected();
        if (javaBackend != null) {
            Object res = javaBackend.executeStrings(autoReconnect, true, "HGET", key, field);
            return res == null ? null : res.toString();
        }
        int kLen = writeArgString(0, key);
        int fLen = writeArgString(kLen, field);
        MemorySegment fieldSlice = argBuf.asSlice(kLen, fLen);
        int rc = RdmaEngineNative.cmdHget(engHandle, argBuf, kLen, fieldSlice, fLen, outPtr, outLen);
        if (rc < 0 && canRetryMidFlight(true) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdHget(engHandle, argBuf, kLen, fieldSlice, fLen, outPtr, outLen);
        }
        if (rc < 0) {
            throw new RdmaException("HGET failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        if (rc == 0) {
            return null;
        }
        return RdmaEngineNative.readString(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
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
        if (res == null) {
            return null;
        }
        if (res instanceof Number n) {
            return n.doubleValue();
        }
        String s = res.toString();
        if ("inf".equalsIgnoreCase(s) || "+inf".equalsIgnoreCase(s)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-inf".equalsIgnoreCase(s)) {
            return Double.NEGATIVE_INFINITY;
        }
        return Double.parseDouble(s);
    }

    @SuppressWarnings("unchecked")
    public List<String> zrange(String key, long start, long stop) {
        return (List<String>) execute("ZRANGE", key, Long.toString(start), Long.toString(stop));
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
        String cmdUpper = args[0] != null ? args[0].toUpperCase(Locale.ROOT) : "";
        ensureConnectedForCommand(cmdUpper);
        if (javaBackend != null) {
            return javaBackend.executeStrings(autoReconnect, false, args);
        }
        boolean wasInTx = inTransactionOrWatch();
        boolean isTxEnd = "EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper);
        ensureArgvCapacity(args.length);

        int offset = 0;
        for (int i = 0; i < args.length; i++) {
            int len = writeArgString(offset, args[i]);
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
            offset += len;
        }

        int rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
        if (rc != RdmaNative.OK && !wasInTx && !isTxEnd && canRetryMidFlight(false)
                && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
        }
        if (rc != RdmaNative.OK) {
            throw new RdmaException("Command failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return RdmaEngineNative.decodeReply(replySlot, 0L, false);
    }

    public Object executeRaw(byte[]... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        String cmdUpper = args[0] != null ? new String(args[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT) : "";
        ensureConnectedForCommand(cmdUpper);
        if (javaBackend != null) {
            return javaBackend.executeBytes(autoReconnect, false, true, args);
        }
        boolean wasInTx = inTransactionOrWatch();
        boolean isTxEnd = "EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper);
        ensureArgvCapacity(args.length);

        int offset = 0;
        for (int i = 0; i < args.length; i++) {
            int len = writeArgBytes(offset, args[i]);
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
            offset += len;
        }

        int rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
        if (rc != RdmaNative.OK && !wasInTx && !isTxEnd && canRetryMidFlight(false)
                && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.cmdExec(engHandle, args.length, argvPtrs, argvLens, replySlot);
        }
        if (rc != RdmaNative.OK) {
            throw new RdmaException("Command failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return RdmaEngineNative.decodeReply(replySlot, 0L, true);
    }

    /*
     * ===================================================================== C-Side Zero-Copy Pipelined Batching
     * =====================================================================
     */

    public ValkeyRdmaBatch batch() {
        if (closed) {
            throw new RdmaException("Connection is closed");
        }
        if (javaBackend != null) {
            javaBackend.batchReset();
            ensureConnected();
            return new ValkeyRdmaBatch(this);
        }
        if (engHandle != null && !engHandle.equals(MemorySegment.NULL)) {
            RdmaEngineNative.batchReset(engHandle);
        }
        ensureConnected();
        return new ValkeyRdmaBatch(this);
    }

    /**
     * Execute {@code count} pipelined PINGs inside ONE single C FFM call (zero Java allocations).
     */
    public int pingBurst(int count) {
        ensureConnected();
        if (javaBackend != null) {
            return javaBackend.pingBurst(count, autoReconnect);
        }
        int rc = RdmaEngineNative.batchPingExec(engHandle, count);
        if (rc < 0 && canRetryMidFlight(true) && !RdmaEngineNative.engineIsConnected(engHandle)) {
            reconnect();
            rc = RdmaEngineNative.batchPingExec(engHandle, count);
        }
        if (rc < 0) {
            throw new RdmaException("pingBurst failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return rc;
    }

    void batchAddPing() {
        ensureOpen();
        if (javaBackend != null) {
            javaBackend.batchAdd("PING");
            return;
        }
        RdmaEngineNative.batchAddPing(engHandle);
    }

    void batchAddStringCommand(String... args) {
        ensureOpen();
        if (javaBackend != null) {
            javaBackend.batchAdd(args);
            return;
        }
        ensureArgvCapacity(args.length);
        int offset = 0;
        for (int i = 0; i < args.length; i++) {
            int len = writeArgString(offset, args[i]);
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
            offset += len;
        }
        int rc = RdmaEngineNative.batchAdd(engHandle, args.length, argvPtrs, argvLens);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("batchAdd failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
    }

    void batchAddGet(String key) {
        ensureOpen();
        if (javaBackend != null) {
            javaBackend.batchAdd("GET", key);
            return;
        }
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.batchAddGet(engHandle, argBuf, kLen);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("batchAddGet failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
    }

    void batchAddSet(String key, String value) {
        ensureOpen();
        if (javaBackend != null) {
            javaBackend.batchAdd("SET", key, value);
            return;
        }
        int kLen = writeArgString(0, key);
        int vLen = writeArgString(kLen, value);
        int rc = RdmaEngineNative.batchAddSet(engHandle, argBuf, kLen, argBuf.asSlice(kLen, vLen), vLen);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("batchAddSet failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
    }

    List<Object> batchExec(int expectedCount) {
        ensureOpen();
        if (javaBackend != null) {
            return javaBackend.batchExec(false);
        }
        if (expectedCount > batchReplyCap) {
            batchReplyCap = Math.max(expectedCount, batchReplyCap * 2);
            batchReplyBuf = scratchArena.allocate(RdmaEngineNative.REPLY_SIZE * batchReplyCap);
        }
        int count = RdmaEngineNative.batchExec(engHandle, batchReplyBuf, batchReplyCap);
        if (count < 0) {
            throw new RdmaException("batchExec failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        List<Object> results = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            results.add(RdmaEngineNative.decodeReply(batchReplyBuf, i * RdmaEngineNative.REPLY_SIZE, false));
        }
        return results;
    }

    int batchExecAndDiscard() {
        ensureOpen();
        if (javaBackend != null) {
            return javaBackend.batchExecAndDiscard();
        }
        int count = RdmaEngineNative.batchExec(engHandle, MemorySegment.NULL, 0);
        if (count < 0) {
            throw new RdmaException("batchExec failed: " + RdmaEngineNative.engineLastError(engHandle));
        }
        return count;
    }

    /*
     * ===================================================================== Off-Heap Scratch Helpers
     * =====================================================================
     */

    private int writeArgString(int offset, String s) {
        int len = s.length();
        int utf8Len = RdmaRespCodec.utf8Length(s);
        ensureArgBufCapacity(offset + utf8Len);
        if (utf8Len == len) {
            for (int i = 0; i < len; i++) {
                argBuf.set(ValueLayout.JAVA_BYTE, offset + i, (byte) s.charAt(i));
            }
        } else {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
        }
        return utf8Len;
    }

    private int writeArgBytes(int offset, byte[] bytes) {
        ensureArgBufCapacity(offset + bytes.length);
        if (bytes.length > 0) {
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
        }
        return bytes.length;
    }

    private void ensureArgBufCapacity(int needed) {
        if (argBuf.byteSize() < needed) {
            long ncap = Math.max((long) needed, argBuf.byteSize() * 2);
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

    private void ensureOpen() {
        if (closed || (engHandle == null && javaBackend == null)) {
            throw new RdmaException("ValkeyRdmaConnection is closed");
        }
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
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
    }

}
