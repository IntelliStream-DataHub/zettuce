package ai.intellistream.zettuce.spring;

import ai.intellistream.zettuce.RdmaException;
import ai.intellistream.zettuce.ValkeyCommandException;
import ai.intellistream.zettuce.ValkeyRdmaConnection;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.Metric;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.AbstractRedisConnection;
import org.springframework.data.redis.connection.DataType;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisCommands;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.connection.RedisHashCommands;
import org.springframework.data.redis.connection.RedisHyperLogLogCommands;
import org.springframework.data.redis.connection.RedisKeyCommands;
import org.springframework.data.redis.connection.RedisListCommands;
import org.springframework.data.redis.connection.RedisPipelineException;
import org.springframework.data.redis.connection.RedisScriptingCommands;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.connection.RedisSetCommands;
import org.springframework.data.redis.connection.RedisStreamCommands;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.connection.RedisZSetCommands;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.connection.Subscription;
import org.springframework.data.redis.connection.zset.DefaultTuple;
import org.springframework.data.redis.connection.zset.Tuple;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.KeyScanOptions;
import org.springframework.data.redis.core.ScanCursor;
import org.springframework.data.redis.core.ScanIteration;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.types.Expiration;

/**
 * Spring Data Redis {@link org.springframework.data.redis.connection.RedisConnection} backed by a
 * {@link ValkeyRdmaConnection} (typically leased from a {@link ai.intellistream.zettuce.ValkeyRdmaPool}).
 * <p>
 * Binary-safe end to end via {@link ValkeyRdmaConnection#executeRaw(byte[]...)}, supporting {@code RedisTemplate},
 * {@code StringRedisTemplate}, {@code RedisCacheManager} ({@code @Cacheable}, {@code @CachePut}, {@code @CacheEvict}),
 * transactions ({@code MULTI}/{@code EXEC}), and pipelines.
 *
 * @since 1.0
 */
public final class ZettuceRedisConnection extends AbstractRedisConnection {

    private record DeferredOp(byte[][] args, Function<Object, Object> converter) {
    }

    private final ValkeyRdmaConnection raw;
    private volatile boolean closed;
    private boolean queueing;
    private boolean pipelining;
    private final List<DeferredOp> pipelineOps = new ArrayList<>();
    private final List<Function<Object, Object>> txConverters = new ArrayList<>();

    private RedisKeyCommands keyCmds;
    private RedisStringCommands stringCmds;
    private RedisHashCommands hashCmds;
    private RedisListCommands listCmds;
    private RedisSetCommands setCmds;
    private RedisZSetCommands zSetCmds;
    private RedisServerCommands serverCmds;
    private RedisScriptingCommands scriptingCmds;
    private RedisGeoCommands geoCmds;
    private RedisHyperLogLogCommands hllCmds;
    private RedisStreamCommands streamCmds;

    public ZettuceRedisConnection(ValkeyRdmaConnection raw) {
        this.raw = Objects.requireNonNull(raw, "raw connection must not be null");
    }

    /* ---------------------------------------------------------------------
     * Lifecycle, Native Access, Execute, Tx & Pipeline
     * --------------------------------------------------------------------- */

    @Override
    public void close() throws DataAccessException {
        if (!closed) {
            closed = true;
            try {
                raw.close();
            } catch (RuntimeException ex) {
                throw translate(ex);
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed || !raw.isOpen();
    }

    @Override
    public Object getNativeConnection() {
        return raw;
    }

    @Override
    public boolean isQueueing() {
        return queueing;
    }

    @Override
    public boolean isPipelined() {
        return pipelining;
    }

    @Override
    public void openPipeline() {
        if (queueing) {
            throw new InvalidDataAccessApiUsageException("Cannot open pipeline while a MULTI transaction is active");
        }
        this.pipelining = true;
    }

    /**
     * Flushes queued pipeline operations sequentially over the underlying binary-safe connection.
     * Server-side command errors ({@link ValkeyCommandException}) are collected while remaining commands continue;
     * transport errors abort the remaining commands immediately to avoid repeated reconnect stalls.
     */
    @Override
    public List<Object> closePipeline() throws RedisPipelineException {
        if (!pipelining) {
            return Collections.emptyList();
        }
        pipelining = false;
        List<DeferredOp> ops = new ArrayList<>(pipelineOps);
        pipelineOps.clear();
        List<Object> results = new ArrayList<>(ops.size());
        RuntimeException firstError = null;
        RuntimeException transportAbort = null;
        for (DeferredOp op : ops) {
            if (transportAbort != null) {
                results.add(transportAbort);
                continue;
            }
            Object reply;
            try {
                reply = raw.executeRaw(op.args());
            } catch (ValkeyCommandException vce) {
                RuntimeException translated = translate(vce);
                if (firstError == null) {
                    firstError = translated;
                }
                results.add(translated);
                continue;
            } catch (RdmaException re) {
                RuntimeException translated = translate(re);
                if (firstError == null) {
                    firstError = translated;
                }
                transportAbort = translated;
                results.add(translated);
                continue;
            } catch (RuntimeException ex) {
                RuntimeException translated = translate(ex);
                if (firstError == null) {
                    firstError = translated;
                }
                results.add(translated);
                continue;
            }
            if (reply instanceof ValkeyCommandException vce) {
                RuntimeException translated = translate(vce);
                if (firstError == null) {
                    firstError = translated;
                }
                results.add(translated);
                continue;
            }
            try {
                results.add(op.converter().apply(reply));
            } catch (RuntimeException ex) {
                RuntimeException translated = translate(ex);
                if (firstError == null) {
                    firstError = translated;
                }
                results.add(translated);
            }
        }
        if (firstError != null) {
            throw new RedisPipelineException(firstError, results);
        }
        return results;
    }

    @Override
    public Object execute(String command, byte[]... args) {
        byte[][] full = new byte[args.length + 1][];
        full[0] = ascii(command);
        System.arraycopy(args, 0, full, 1, args.length);
        return dispatch(full, Function.identity());
    }

    @Override
    public void select(int dbIndex) {
        dispatch(new byte[][] { ascii("SELECT"), ascii(Integer.toString(dbIndex)) }, Function.identity());
    }

    @Override
    public byte[] echo(byte[] message) {
        return dispatch(new byte[][] { ascii("ECHO"), message }, ZettuceRedisConnection::asBytes);
    }

    @Override
    public String ping() {
        return dispatch(new byte[][] { ascii("PING") }, ZettuceRedisConnection::asString);
    }

    @Override
    public void multi() {
        if (pipelining) {
            throw new InvalidDataAccessApiUsageException(
                    "MULTI transactions inside openPipeline() are not supported; execute MULTI/EXEC directly");
        }
        try {
            raw.executeRaw(ascii("MULTI"));
            queueing = true;
            txConverters.clear();
        } catch (RuntimeException ex) {
            throw translate(ex);
        }
    }

    @Override
    public List<Object> exec() {
        if (pipelining) {
            throw new InvalidDataAccessApiUsageException(
                    "EXEC inside openPipeline() is not supported; execute MULTI/EXEC directly");
        }
        try {
            Object res = raw.executeRaw(ascii("EXEC"));
            queueing = false;
            List<Function<Object, Object>> convs = new ArrayList<>(txConverters);
            txConverters.clear();
            if (res == null) {
                return null;
            }
            if (res instanceof List<?> list) {
                List<Object> out = new ArrayList<>(list.size());
                for (int i = 0; i < list.size(); i++) {
                    Object item = list.get(i);
                    if (item instanceof ValkeyCommandException vce) {
                        throw translate(vce);
                    }
                    Function<Object, Object> c = i < convs.size() ? convs.get(i) : Function.identity();
                    out.add(c.apply(item));
                }
                return out;
            }
            return Collections.singletonList(res);
        } catch (RuntimeException ex) {
            queueing = false;
            txConverters.clear();
            throw translate(ex);
        }
    }

    @Override
    public void discard() {
        if (pipelining) {
            throw new InvalidDataAccessApiUsageException(
                    "DISCARD inside openPipeline() is not supported; execute MULTI/DISCARD directly");
        }
        try {
            raw.executeRaw(ascii("DISCARD"));
        } catch (RuntimeException ex) {
            throw translate(ex);
        } finally {
            queueing = false;
            txConverters.clear();
        }
    }

    @Override
    public void watch(byte[]... keys) {
        byte[][] args = prepend(ascii("WATCH"), keys);
        dispatch(args, Function.identity());
    }

    @Override
    public void unwatch() {
        dispatch(new byte[][] { ascii("UNWATCH") }, Function.identity());
    }

    @Override
    public boolean isSubscribed() {
        return false;
    }

    @Override
    public Subscription getSubscription() {
        return null;
    }

    @Override
    public Long publish(byte[] channel, byte[] message) {
        return dispatch(new byte[][] { ascii("PUBLISH"), channel, message }, ZettuceRedisConnection::asLong);
    }

    @Override
    public void subscribe(MessageListener listener, byte[]... channels) {
        throw new UnsupportedOperationException(
                "Blocking subscribe is not supported on pooled ZettuceRedisConnection; use ValkeyRdmaConnection.subscribe()");
    }

    @Override
    public void pSubscribe(MessageListener listener, byte[]... patterns) {
        throw new UnsupportedOperationException(
                "Blocking pSubscribe is not supported on pooled ZettuceRedisConnection; use ValkeyRdmaConnection.psubscribe()");
    }

    /* ---------------------------------------------------------------------
     * Command Providers
     * --------------------------------------------------------------------- */

    @Override public RedisCommands commands() { return this; }
    @Override public RedisKeyCommands keyCommands() { return keyCmds != null ? keyCmds : (keyCmds = proxyFor(RedisKeyCommands.class, new KeyCommandsImpl())); }
    @Override public RedisStringCommands stringCommands() { return stringCmds != null ? stringCmds : (stringCmds = proxyFor(RedisStringCommands.class, new StringCommandsImpl())); }
    @Override public RedisHashCommands hashCommands() { return hashCmds != null ? hashCmds : (hashCmds = proxyFor(RedisHashCommands.class, new HashCommandsImpl())); }
    @Override public RedisListCommands listCommands() { return listCmds != null ? listCmds : (listCmds = proxyFor(RedisListCommands.class, new ListCommandsImpl())); }
    @Override public RedisSetCommands setCommands() { return setCmds != null ? setCmds : (setCmds = proxyFor(RedisSetCommands.class, new SetCommandsImpl())); }
    @Override public RedisZSetCommands zSetCommands() { return zSetCmds != null ? zSetCmds : (zSetCmds = proxyFor(RedisZSetCommands.class, new ZSetCommandsImpl())); }
    @Override public RedisServerCommands serverCommands() { return serverCmds != null ? serverCmds : (serverCmds = proxyFor(RedisServerCommands.class, new ServerCommandsImpl())); }
    @Override public RedisScriptingCommands scriptingCommands() { return scriptingCmds != null ? scriptingCmds : (scriptingCmds = proxyFor(RedisScriptingCommands.class, new ScriptingCommandsImpl())); }
    @Override public RedisGeoCommands geoCommands() { return geoCmds != null ? geoCmds : (geoCmds = proxyFor(RedisGeoCommands.class, new GeoCommandsImpl())); }
    @Override public RedisHyperLogLogCommands hyperLogLogCommands() { return hllCmds != null ? hllCmds : (hllCmds = proxyFor(RedisHyperLogLogCommands.class, new HyperLogLogCommandsImpl())); }
    @Override public RedisStreamCommands streamCommands() { return streamCmds != null ? streamCmds : (streamCmds = proxyFor(RedisStreamCommands.class, new StreamCommandsImpl())); }

    /* ---------------------------------------------------------------------
     * Core Dispatch & Conversion Helpers
     * --------------------------------------------------------------------- */

    @SuppressWarnings("unchecked")
    private <T> T dispatch(byte[][] args, Function<Object, T> converter) {
        if (pipelining) {
            pipelineOps.add(new DeferredOp(args, (Function<Object, Object>) converter));
            return null;
        }
        try {
            Object reply = raw.executeRaw(args);
            if (queueing) {
                txConverters.add((Function<Object, Object>) converter);
                return null;
            }
            return converter.apply(reply);
        } catch (RuntimeException ex) {
            throw translate(ex);
        }
    }

    private static RuntimeException translate(RuntimeException ex) {
        DataAccessException translated = ZettuceExceptionConverter.INSTANCE.translateExceptionIfPossible(ex);
        return translated != null ? translated : ex;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[][] prepend(byte[] head, byte[]... tail) {
        byte[][] out = new byte[tail.length + 1][];
        out[0] = head;
        System.arraycopy(tail, 0, out, 1, tail.length);
        return out;
    }

    private static byte[][] prepend2(byte[] a, byte[] b, byte[]... tail) {
        byte[][] out = new byte[tail.length + 2][];
        out[0] = a;
        out[1] = b;
        System.arraycopy(tail, 0, out, 2, tail.length);
        return out;
    }

    private static byte[] asBytes(Object obj) {
        if (obj == null) return null;
        if (obj instanceof byte[] b) return b;
        return obj.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String asString(Object obj) {
        if (obj == null) return null;
        if (obj instanceof byte[] b) return new String(b, StandardCharsets.UTF_8);
        return obj.toString();
    }

    private static Long asLong(Object obj) {
        if (obj == null) return null;
        if (obj instanceof Number n) return n.longValue();
        return Long.parseLong(asString(obj));
    }

    private static Double asDouble(Object obj) {
        if (obj == null) return null;
        if (obj instanceof Number n) return n.doubleValue();
        String s = asString(obj);
        if ("inf".equalsIgnoreCase(s) || "+inf".equalsIgnoreCase(s)) return Double.POSITIVE_INFINITY;
        if ("-inf".equalsIgnoreCase(s)) return Double.NEGATIVE_INFINITY;
        if ("nan".equalsIgnoreCase(s)) return Double.NaN;
        return Double.parseDouble(s);
    }

    private static Boolean asBoolean(Object obj) {
        if (obj == null) return Boolean.FALSE;
        if (obj instanceof Boolean b) return b;
        if (obj instanceof Number n) return n.longValue() != 0L;
        String s = asString(obj);
        return "OK".equalsIgnoreCase(s) || "1".equals(s) || "true".equalsIgnoreCase(s);
    }

    private static List<byte[]> asByteList(Object obj) {
        if (!(obj instanceof List<?> list)) return Collections.emptyList();
        List<byte[]> out = new ArrayList<>(list.size());
        for (Object o : list) {
            out.add(asBytes(o));
        }
        return out;
    }

    private static Set<byte[]> asByteSet(Object obj) {
        if (!(obj instanceof List<?> list)) return Collections.emptySet();
        Set<byte[]> out = new LinkedHashSet<>(list.size());
        for (Object o : list) {
            out.add(asBytes(o));
        }
        return out;
    }

    private static Map<byte[], byte[]> asByteMap(Object obj) {
        if (obj instanceof Map<?, ?> map) {
            Map<byte[], byte[]> out = new LinkedHashMap<>(map.size());
            for (Map.Entry<?, ?> e : map.entrySet()) {
                out.put(asBytes(e.getKey()), asBytes(e.getValue()));
            }
            return out;
        }
        if (obj instanceof List<?> list) {
            Map<byte[], byte[]> out = new LinkedHashMap<>(list.size() / 2);
            for (int i = 0; i + 1 < list.size(); i += 2) {
                out.put(asBytes(list.get(i)), asBytes(list.get(i + 1)));
            }
            return out;
        }
        return Collections.emptyMap();
    }

    /* ---------------------------------------------------------------------
     * Concrete Command Delegates (Key, String, Hash, List, Set, ZSet, Server, Scripting, Geo, HLL, Stream)
     * --------------------------------------------------------------------- */

    @SuppressWarnings("unused")
    private final class KeyCommandsImpl {

        public Boolean exists(byte[] key) {
            return dispatch(new byte[][] { ascii("EXISTS"), key }, ZettuceRedisConnection::asBoolean);
        }

        public Long exists(byte[]... keys) {
            return dispatch(prepend(ascii("EXISTS"), keys), ZettuceRedisConnection::asLong);
        }

        public Long del(byte[]... keys) {
            if (keys.length == 0) return 0L;
            return dispatch(prepend(ascii("DEL"), keys), ZettuceRedisConnection::asLong);
        }

        public Long unlink(byte[]... keys) {
            if (keys.length == 0) return 0L;
            return dispatch(prepend(ascii("UNLINK"), keys), ZettuceRedisConnection::asLong);
        }

        public Boolean copy(byte[] sourceKey, byte[] targetKey, boolean replace) {
            byte[][] args = replace
                    ? new byte[][] { ascii("COPY"), sourceKey, targetKey, ascii("REPLACE") }
                    : new byte[][] { ascii("COPY"), sourceKey, targetKey };
            return dispatch(args, ZettuceRedisConnection::asBoolean);
        }

        public DataType type(byte[] key) {
            return dispatch(new byte[][] { ascii("TYPE"), key }, r -> {
                String code = asString(r);
                return code == null ? DataType.NONE : DataType.fromCode(code);
            });
        }

        public Set<byte[]> keys(byte[] pattern) {
            return dispatch(new byte[][] { ascii("KEYS"), pattern }, ZettuceRedisConnection::asByteSet);
        }

        public Cursor<byte[]> scan(ScanOptions options) {
            if (queueing || pipelining) {
                throw new InvalidDataAccessApiUsageException("SCAN cannot be executed inside a MULTI transaction or pipeline");
            }
            ScanOptions opts = options != null ? options : ScanOptions.NONE;
            return new ScanCursor<byte[]>(opts) {
                @Override
                protected ScanIteration<byte[]> doScan(CursorId cursorId, ScanOptions scanOptions) {
                    List<byte[]> args = new ArrayList<>(6);
                    args.add(ascii("SCAN"));
                    args.add(ascii(cursorId.getCursorId()));
                    if (scanOptions.getBytePattern() != null) {
                        args.add(ascii("MATCH"));
                        args.add(scanOptions.getBytePattern());
                    } else if (scanOptions.getPattern() != null) {
                        args.add(ascii("MATCH"));
                        args.add(scanOptions.getPattern().getBytes(StandardCharsets.UTF_8));
                    }
                    if (scanOptions.getCount() != null) {
                        args.add(ascii("COUNT"));
                        args.add(ascii(Long.toString(scanOptions.getCount())));
                    }
                    if (scanOptions instanceof KeyScanOptions kso && kso.getType() != null) {
                        args.add(ascii("TYPE"));
                        args.add(ascii(kso.getType()));
                    }
                    try {
                        Object reply = raw.executeRaw(args.toArray(byte[][]::new));
                        if (reply instanceof List<?> pair && pair.size() >= 2) {
                            String next = asString(pair.get(0));
                            List<byte[]> items = asByteList(pair.get(1));
                            return new ScanIteration<>(CursorId.of(next), items);
                        }
                        return new ScanIteration<>(CursorId.initial(), Collections.emptyList());
                    } catch (RuntimeException ex) {
                        throw translate(ex);
                    }
                }
            }.open();
        }

        public Boolean expire(byte[] key, long seconds) {
            return dispatch(new byte[][] { ascii("EXPIRE"), key, ascii(Long.toString(seconds)) }, ZettuceRedisConnection::asBoolean);
        }

        public Boolean pExpire(byte[] key, long millis) {
            return dispatch(new byte[][] { ascii("PEXPIRE"), key, ascii(Long.toString(millis)) }, ZettuceRedisConnection::asBoolean);
        }

        public Boolean expireAt(byte[] key, long unixTimeSeconds) {
            return dispatch(new byte[][] { ascii("EXPIREAT"), key, ascii(Long.toString(unixTimeSeconds)) },
                    ZettuceRedisConnection::asBoolean);
        }

        public Boolean pExpireAt(byte[] key, long unixTimeMillis) {
            return dispatch(new byte[][] { ascii("PEXPIREAT"), key, ascii(Long.toString(unixTimeMillis)) },
                    ZettuceRedisConnection::asBoolean);
        }

        public Boolean persist(byte[] key) {
            return dispatch(new byte[][] { ascii("PERSIST"), key }, ZettuceRedisConnection::asBoolean);
        }

        public Long ttl(byte[] key) {
            return dispatch(new byte[][] { ascii("TTL"), key }, ZettuceRedisConnection::asLong);
        }

        public Long ttl(byte[] key, TimeUnit timeUnit) {
            return dispatch(new byte[][] { ascii("TTL"), key }, r -> {
                Long s = asLong(r);
                if (s == null || s < 0L) return s;
                return timeUnit.convert(s, TimeUnit.SECONDS);
            });
        }

        public Long pTtl(byte[] key) {
            return dispatch(new byte[][] { ascii("PTTL"), key }, ZettuceRedisConnection::asLong);
        }

        public Long pTtl(byte[] key, TimeUnit timeUnit) {
            return dispatch(new byte[][] { ascii("PTTL"), key }, r -> {
                Long ms = asLong(r);
                if (ms == null || ms < 0L) return ms;
                return timeUnit.convert(ms, TimeUnit.MILLISECONDS);
            });
        }
    }

    @SuppressWarnings("unused")
    private final class StringCommandsImpl {

        public byte[] get(byte[] key) {
            return dispatch(new byte[][] { ascii("GET"), key }, ZettuceRedisConnection::asBytes);
        }

        public byte[] getDel(byte[] key) {
            return dispatch(new byte[][] { ascii("GETDEL"), key }, ZettuceRedisConnection::asBytes);
        }

        public byte[] getEx(byte[] key, Expiration expiration) {
            List<byte[]> args = new ArrayList<>(4);
            args.add(ascii("GETEX"));
            args.add(key);
            if (expiration != null) {
                if (expiration.isPersistent()) {
                    args.add(ascii("PERSIST"));
                } else if (!expiration.isKeepTtl()) {
                    if (expiration.isUnixTimestamp()) {
                        args.add(ascii("PXAT"));
                        args.add(ascii(Long.toString(expiration.getExpirationTimeInMilliseconds())));
                    } else {
                        args.add(ascii("PX"));
                        args.add(ascii(Long.toString(expiration.getExpirationTimeInMilliseconds())));
                    }
                }
            }
            return dispatch(args.toArray(byte[][]::new), ZettuceRedisConnection::asBytes);
        }

        public byte[] getSet(byte[] key, byte[] value) {
            return dispatch(new byte[][] { ascii("SET"), key, value, ascii("GET") }, ZettuceRedisConnection::asBytes);
        }

        public List<byte[]> mGet(byte[]... keys) {
            if (keys.length == 0) return Collections.emptyList();
            return dispatch(prepend(ascii("MGET"), keys), ZettuceRedisConnection::asByteList);
        }

        public Boolean set(byte[] key, byte[] value) {
            return dispatch(new byte[][] { ascii("SET"), key, value }, ZettuceRedisConnection::asBoolean);
        }

        public Boolean set(byte[] key, byte[] value, Expiration expiration, RedisStringCommands.SetOption option) {
            List<byte[]> args = new ArrayList<>(6);
            args.add(ascii("SET"));
            args.add(key);
            args.add(value);
            appendExpiration(args, expiration);
            appendSetOption(args, option);
            return dispatch(args.toArray(byte[][]::new), ZettuceRedisConnection::asBoolean);
        }

        public byte[] setGet(byte[] key, byte[] value, Expiration expiration, RedisStringCommands.SetOption option) {
            List<byte[]> args = new ArrayList<>(7);
            args.add(ascii("SET"));
            args.add(key);
            args.add(value);
            args.add(ascii("GET"));
            appendExpiration(args, expiration);
            appendSetOption(args, option);
            return dispatch(args.toArray(byte[][]::new), ZettuceRedisConnection::asBytes);
        }

        private void appendExpiration(List<byte[]> args, Expiration expiration) {
            if (expiration == null || expiration.isPersistent()) {
                return;
            }
            if (expiration.isKeepTtl()) {
                args.add(ascii("KEEPTTL"));
            } else if (expiration.isUnixTimestamp()) {
                args.add(ascii("PXAT"));
                args.add(ascii(Long.toString(expiration.getExpirationTimeInMilliseconds())));
            } else {
                args.add(ascii("PX"));
                args.add(ascii(Long.toString(expiration.getExpirationTimeInMilliseconds())));
            }
        }

        private void appendSetOption(List<byte[]> args, RedisStringCommands.SetOption option) {
            if (option == RedisStringCommands.SetOption.SET_IF_ABSENT) {
                args.add(ascii("NX"));
            } else if (option == RedisStringCommands.SetOption.SET_IF_PRESENT) {
                args.add(ascii("XX"));
            }
        }

        public Boolean setNX(byte[] key, byte[] value) {
            return dispatch(new byte[][] { ascii("SET"), key, value, ascii("NX") }, ZettuceRedisConnection::asBoolean);
        }

        public Boolean setEx(byte[] key, long seconds, byte[] value) {
            return dispatch(new byte[][] { ascii("SET"), key, value, ascii("EX"), ascii(Long.toString(seconds)) },
                    ZettuceRedisConnection::asBoolean);
        }

        public Boolean pSetEx(byte[] key, long milliseconds, byte[] value) {
            return dispatch(new byte[][] { ascii("SET"), key, value, ascii("PX"), ascii(Long.toString(milliseconds)) },
                    ZettuceRedisConnection::asBoolean);
        }

        public Boolean mSet(Map<byte[], byte[]> tuple) {
            if (tuple.isEmpty()) return Boolean.TRUE;
            byte[][] args = new byte[1 + tuple.size() * 2][];
            args[0] = ascii("MSET");
            int i = 1;
            for (Map.Entry<byte[], byte[]> e : tuple.entrySet()) {
                args[i++] = e.getKey();
                args[i++] = e.getValue();
            }
            return dispatch(args, ZettuceRedisConnection::asBoolean);
        }

        public Long incr(byte[] key) {
            return dispatch(new byte[][] { ascii("INCR"), key }, ZettuceRedisConnection::asLong);
        }

        public Long incrBy(byte[] key, long value) {
            return dispatch(new byte[][] { ascii("INCRBY"), key, ascii(Long.toString(value)) }, ZettuceRedisConnection::asLong);
        }

        public Long decr(byte[] key) {
            return dispatch(new byte[][] { ascii("DECR"), key }, ZettuceRedisConnection::asLong);
        }

        public Long decrBy(byte[] key, long value) {
            return dispatch(new byte[][] { ascii("DECRBY"), key, ascii(Long.toString(value)) }, ZettuceRedisConnection::asLong);
        }

        public Boolean setBit(byte[] key, long offset, boolean value) {
            return dispatch(new byte[][] { ascii("SETBIT"), key, ascii(Long.toString(offset)), ascii(value ? "1" : "0") },
                    ZettuceRedisConnection::asBoolean);
        }

        public Boolean getBit(byte[] key, long offset) {
            return dispatch(new byte[][] { ascii("GETBIT"), key, ascii(Long.toString(offset)) }, ZettuceRedisConnection::asBoolean);
        }

        public Long bitCount(byte[] key) {
            return dispatch(new byte[][] { ascii("BITCOUNT"), key }, ZettuceRedisConnection::asLong);
        }

        public Long bitCount(byte[] key, long start, long end) {
            return dispatch(new byte[][] { ascii("BITCOUNT"), key, ascii(Long.toString(start)), ascii(Long.toString(end)) },
                    ZettuceRedisConnection::asLong);
        }

        public Long bitOp(RedisStringCommands.BitOperation op, byte[] destination, byte[]... keys) {
            byte[][] args = new byte[3 + keys.length][];
            args[0] = ascii("BITOP");
            args[1] = ascii(op.name());
            args[2] = destination;
            System.arraycopy(keys, 0, args, 3, keys.length);
            return dispatch(args, ZettuceRedisConnection::asLong);
        }

        public Long bitPos(byte[] key, boolean bit) {
            return dispatch(new byte[][] { ascii("BITPOS"), key, ascii(bit ? "1" : "0") }, ZettuceRedisConnection::asLong);
        }
    }

    @SuppressWarnings("unused")
    private final class HashCommandsImpl {

        public Boolean hSet(byte[] key, byte[] field, byte[] value) {
            return dispatch(new byte[][] { ascii("HSET"), key, field, value }, ZettuceRedisConnection::asBoolean);
        }

        public void hMSet(byte[] key, Map<byte[], byte[]> hashes) {
            if (hashes.isEmpty()) return;
            byte[][] args = new byte[2 + hashes.size() * 2][];
            args[0] = ascii("HSET");
            args[1] = key;
            int i = 2;
            for (Map.Entry<byte[], byte[]> e : hashes.entrySet()) {
                args[i++] = e.getKey();
                args[i++] = e.getValue();
            }
            dispatch(args, Function.identity());
        }

        public byte[] hGet(byte[] key, byte[] field) {
            return dispatch(new byte[][] { ascii("HGET"), key, field }, ZettuceRedisConnection::asBytes);
        }

        public List<byte[]> hMGet(byte[] key, byte[]... fields) {
            if (fields.length == 0) return Collections.emptyList();
            return dispatch(prepend2(ascii("HMGET"), key, fields), ZettuceRedisConnection::asByteList);
        }

        public Map<byte[], byte[]> hGetAll(byte[] key) {
            return dispatch(new byte[][] { ascii("HGETALL"), key }, ZettuceRedisConnection::asByteMap);
        }

        public Long hDel(byte[] key, byte[]... fields) {
            if (fields.length == 0) return 0L;
            return dispatch(prepend2(ascii("HDEL"), key, fields), ZettuceRedisConnection::asLong);
        }

        public Boolean hExists(byte[] key, byte[] field) {
            return dispatch(new byte[][] { ascii("HEXISTS"), key, field }, ZettuceRedisConnection::asBoolean);
        }

        public Long hLen(byte[] key) {
            return dispatch(new byte[][] { ascii("HLEN"), key }, ZettuceRedisConnection::asLong);
        }

        public Set<byte[]> hKeys(byte[] key) {
            return dispatch(new byte[][] { ascii("HKEYS"), key }, ZettuceRedisConnection::asByteSet);
        }

        public List<byte[]> hVals(byte[] key) {
            return dispatch(new byte[][] { ascii("HVALS"), key }, ZettuceRedisConnection::asByteList);
        }

        public Long hIncrBy(byte[] key, byte[] field, long delta) {
            return dispatch(new byte[][] { ascii("HINCRBY"), key, field, ascii(Long.toString(delta)) },
                    ZettuceRedisConnection::asLong);
        }
    }

    @SuppressWarnings("unused")
    private final class ListCommandsImpl {

        public Long lPush(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("LPUSH"), key, values), ZettuceRedisConnection::asLong);
        }

        public Long rPush(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("RPUSH"), key, values), ZettuceRedisConnection::asLong);
        }

        public byte[] lPop(byte[] key) {
            return dispatch(new byte[][] { ascii("LPOP"), key }, ZettuceRedisConnection::asBytes);
        }

        public byte[] rPop(byte[] key) {
            return dispatch(new byte[][] { ascii("RPOP"), key }, ZettuceRedisConnection::asBytes);
        }

        public Long lLen(byte[] key) {
            return dispatch(new byte[][] { ascii("LLEN"), key }, ZettuceRedisConnection::asLong);
        }

        public List<byte[]> lRange(byte[] key, long start, long end) {
            return dispatch(new byte[][] { ascii("LRANGE"), key, ascii(Long.toString(start)), ascii(Long.toString(end)) },
                    ZettuceRedisConnection::asByteList);
        }
    }

    @SuppressWarnings("unused")
    private final class SetCommandsImpl {

        public Long sAdd(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("SADD"), key, values), ZettuceRedisConnection::asLong);
        }

        public Long sRem(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("SREM"), key, values), ZettuceRedisConnection::asLong);
        }

        public Set<byte[]> sMembers(byte[] key) {
            return dispatch(new byte[][] { ascii("SMEMBERS"), key }, ZettuceRedisConnection::asByteSet);
        }

        public Boolean sIsMember(byte[] key, byte[] value) {
            return dispatch(new byte[][] { ascii("SISMEMBER"), key, value }, ZettuceRedisConnection::asBoolean);
        }

        public Long sCard(byte[] key) {
            return dispatch(new byte[][] { ascii("SCARD"), key }, ZettuceRedisConnection::asLong);
        }
    }

    @SuppressWarnings("unused")
    private final class ZSetCommandsImpl {

        public Boolean zAdd(byte[] key, double score, byte[] value) {
            return zAdd(key, score, value, RedisZSetCommands.ZAddArgs.empty());
        }

        public Boolean zAdd(byte[] key, double score, byte[] value, RedisZSetCommands.ZAddArgs zargs) {
            List<byte[]> args = new ArrayList<>(8);
            args.add(ascii("ZADD"));
            args.add(key);
            appendZAddArgs(args, zargs);
            args.add(ascii(Double.toString(score)));
            args.add(value);
            return dispatch(args.toArray(byte[][]::new), ZettuceRedisConnection::asBoolean);
        }

        public Long zAdd(byte[] key, Set<Tuple> tuples) {
            return zAdd(key, tuples, RedisZSetCommands.ZAddArgs.empty());
        }

        public Long zAdd(byte[] key, Set<Tuple> tuples, RedisZSetCommands.ZAddArgs zargs) {
            if (tuples.isEmpty()) return 0L;
            List<byte[]> args = new ArrayList<>(6 + tuples.size() * 2);
            args.add(ascii("ZADD"));
            args.add(key);
            appendZAddArgs(args, zargs);
            for (Tuple t : tuples) {
                args.add(ascii(Double.toString(t.getScore())));
                args.add(t.getValue());
            }
            return dispatch(args.toArray(byte[][]::new), ZettuceRedisConnection::asLong);
        }

        private void appendZAddArgs(List<byte[]> args, RedisZSetCommands.ZAddArgs zargs) {
            if (zargs == null || zargs.isEmpty()) return;
            if (zargs.contains(RedisZSetCommands.ZAddArgs.Flag.NX)) args.add(ascii("NX"));
            if (zargs.contains(RedisZSetCommands.ZAddArgs.Flag.XX)) args.add(ascii("XX"));
            if (zargs.contains(RedisZSetCommands.ZAddArgs.Flag.GT)) args.add(ascii("GT"));
            if (zargs.contains(RedisZSetCommands.ZAddArgs.Flag.LT)) args.add(ascii("LT"));
            if (zargs.contains(RedisZSetCommands.ZAddArgs.Flag.CH)) args.add(ascii("CH"));
        }

        public Long zRem(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("ZREM"), key, values), ZettuceRedisConnection::asLong);
        }

        public Double zScore(byte[] key, byte[] value) {
            return dispatch(new byte[][] { ascii("ZSCORE"), key, value }, ZettuceRedisConnection::asDouble);
        }

        public Double zIncrBy(byte[] key, double increment, byte[] value) {
            return dispatch(new byte[][] { ascii("ZINCRBY"), key, ascii(Double.toString(increment)), value },
                    ZettuceRedisConnection::asDouble);
        }

        public Long zCard(byte[] key) {
            return dispatch(new byte[][] { ascii("ZCARD"), key }, ZettuceRedisConnection::asLong);
        }

        public Set<byte[]> zRange(byte[] key, long start, long end) {
            return dispatch(new byte[][] { ascii("ZRANGE"), key, ascii(Long.toString(start)), ascii(Long.toString(end)) },
                    ZettuceRedisConnection::asByteSet);
        }

        public Set<Tuple> zRangeWithScores(byte[] key, long start, long end) {
            return dispatch(
                    new byte[][] { ascii("ZRANGE"), key, ascii(Long.toString(start)), ascii(Long.toString(end)), ascii("WITHSCORES") },
                    obj -> {
                        if (!(obj instanceof List<?> list) || list.isEmpty()) return Collections.emptySet();
                        // RESP3 returns nested [member, score] pairs; RESP2 returns flat [member, score, ...].
                        if (list.get(0) instanceof List<?>) {
                            Set<Tuple> out = new LinkedHashSet<>(list.size());
                            for (Object entry : list) {
                                if (entry instanceof List<?> pair && pair.size() >= 2) {
                                    out.add(new DefaultTuple(asBytes(pair.get(0)), asDouble(pair.get(1))));
                                }
                            }
                            return out;
                        }
                        Set<Tuple> out = new LinkedHashSet<>(list.size() / 2);
                        for (int i = 0; i + 1 < list.size(); i += 2) {
                            out.add(new DefaultTuple(asBytes(list.get(i)), asDouble(list.get(i + 1))));
                        }
                        return out;
                    });
        }
    }

    @SuppressWarnings("unused")
    private final class ServerCommandsImpl {

        public void flushDb() {
            dispatch(new byte[][] { ascii("FLUSHDB") }, Function.identity());
        }

        public void flushAll() {
            dispatch(new byte[][] { ascii("FLUSHALL") }, Function.identity());
        }

        public Long dbSize() {
            return dispatch(new byte[][] { ascii("DBSIZE") }, ZettuceRedisConnection::asLong);
        }

        public Properties info() {
            return dispatch(new byte[][] { ascii("INFO") }, r -> parseInfo(asString(r)));
        }

        public Properties info(String section) {
            return dispatch(new byte[][] { ascii("INFO"), ascii(section) }, r -> parseInfo(asString(r)));
        }

        public void setClientName(byte[] clientName) {
            dispatch(new byte[][] { ascii("CLIENT"), ascii("SETNAME"), clientName }, Function.identity());
        }

        public String getClientName() {
            return dispatch(new byte[][] { ascii("CLIENT"), ascii("GETNAME") }, ZettuceRedisConnection::asString);
        }

        private Properties parseInfo(String text) {
            Properties props = new Properties();
            if (text == null) return props;
            for (String line : text.split("\r?\n")) {
                if (line.isEmpty() || line.startsWith("#")) continue;
                int colon = line.indexOf(':');
                if (colon > 0) {
                    props.setProperty(line.substring(0, colon), line.substring(colon + 1));
                }
            }
            return props;
        }
    }

    @SuppressWarnings("unused")
    private final class ScriptingCommandsImpl {

        public String scriptLoad(byte[] script) {
            return dispatch(new byte[][] { ascii("SCRIPT"), ascii("LOAD"), script }, ZettuceRedisConnection::asString);
        }

        @SuppressWarnings("unchecked")
        public <T> T eval(byte[] script, ReturnType returnType, int numKeys, byte[]... keysAndArgs) {
            byte[][] args = new byte[3 + keysAndArgs.length][];
            args[0] = ascii("EVAL");
            args[1] = script;
            args[2] = ascii(Integer.toString(numKeys));
            System.arraycopy(keysAndArgs, 0, args, 3, keysAndArgs.length);
            return (T) dispatch(args, r -> convertReturnType(r, returnType));
        }

        @SuppressWarnings("unchecked")
        public <T> T evalSha(String scriptSha, ReturnType returnType, int numKeys, byte[]... keysAndArgs) {
            byte[][] args = new byte[3 + keysAndArgs.length][];
            args[0] = ascii("EVALSHA");
            args[1] = ascii(scriptSha);
            args[2] = ascii(Integer.toString(numKeys));
            System.arraycopy(keysAndArgs, 0, args, 3, keysAndArgs.length);
            return (T) dispatch(args, r -> convertReturnType(r, returnType));
        }

        @SuppressWarnings("unchecked")
        public <T> T evalSha(byte[] scriptSha, ReturnType returnType, int numKeys, byte[]... keysAndArgs) {
            return evalSha(new String(scriptSha, StandardCharsets.US_ASCII), returnType, numKeys, keysAndArgs);
        }

        private Object convertReturnType(Object r, ReturnType rt) {
            if (rt == ReturnType.BOOLEAN) {
                return asBoolean(r);
            }
            if (r == null || rt == null) {
                return r;
            }
            return switch (rt) {
                case BOOLEAN -> asBoolean(r);
                case INTEGER -> asLong(r);
                case VALUE, STATUS -> asBytes(r);
                case MULTI -> r;
            };
        }
    }

    @SuppressWarnings("unused")
    private final class GeoCommandsImpl {

        public Long geoAdd(byte[] key, Point point, byte[] member) {
            return dispatch(new byte[][] {
                    ascii("GEOADD"), key,
                    ascii(Double.toString(point.getX())),
                    ascii(Double.toString(point.getY())),
                    member
            }, ZettuceRedisConnection::asLong);
        }

        public List<Point> geoPos(byte[] key, byte[]... members) {
            return dispatch(prepend2(ascii("GEOPOS"), key, members), obj -> {
                if (!(obj instanceof List<?> list)) return Collections.emptyList();
                List<Point> out = new ArrayList<>(list.size());
                for (Object item : list) {
                    if (item instanceof List<?> pair && pair.size() >= 2) {
                        out.add(new Point(asDouble(pair.get(0)), asDouble(pair.get(1))));
                    } else {
                        out.add(null);
                    }
                }
                return out;
            });
        }

        public Distance geoDist(byte[] key, byte[] member1, byte[] member2, Metric metric) {
            String unit = metric != null ? metric.getAbbreviation().toLowerCase(Locale.ROOT) : "m";
            return dispatch(new byte[][] { ascii("GEODIST"), key, member1, member2, ascii(unit) }, obj -> {
                Double d = asDouble(obj);
                return d == null ? null : new Distance(d, metric);
            });
        }
    }

    @SuppressWarnings("unused")
    private final class HyperLogLogCommandsImpl {

        public Long pfAdd(byte[] key, byte[]... values) {
            return dispatch(prepend2(ascii("PFADD"), key, values), ZettuceRedisConnection::asLong);
        }

        public Long pfCount(byte[]... keys) {
            return dispatch(prepend(ascii("PFCOUNT"), keys), ZettuceRedisConnection::asLong);
        }

        public void pfMerge(byte[] destinationKey, byte[]... sourceKeys) {
            dispatch(prepend2(ascii("PFMERGE"), destinationKey, sourceKeys), Function.identity());
        }
    }

    private final class StreamCommandsImpl {
    }

    /* ---------------------------------------------------------------------
     * Lightweight cached method dispatcher for Spring Data Redis command interfaces
     * --------------------------------------------------------------------- */

    private static final ConcurrentHashMap<Class<?>, Map<Method, Method>> DISPATCH_CACHE = new ConcurrentHashMap<>();

    @SuppressWarnings("unchecked")
    private static <T> T proxyFor(Class<T> iface, Object delegate) {
        Map<Method, Method> table = DISPATCH_CACHE.computeIfAbsent(delegate.getClass(), cls -> {
            Map<Method, Method> map = new ConcurrentHashMap<>();
            for (Method m : iface.getMethods()) {
                try {
                    Method target = cls.getMethod(m.getName(), m.getParameterTypes());
                    target.setAccessible(true);
                    map.put(m, target);
                } catch (NoSuchMethodException ignored) {
                }
            }
            return map;
        });
        return (T) Proxy.newProxyInstance(iface.getClassLoader(), new Class<?>[] { iface }, (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return method.invoke(delegate, args);
            }
            Method target = table.get(method);
            if (target != null) {
                try {
                    return target.invoke(delegate, args);
                } catch (InvocationTargetException ite) {
                    Throwable cause = ite.getCause();
                    if (cause instanceof RuntimeException re) throw re;
                    if (cause instanceof Error err) throw err;
                    throw new RuntimeException(cause);
                }
            }
            if (method.isDefault()) {
                return java.lang.reflect.InvocationHandler.invokeDefault(proxy, method, args);
            }
            throw new UnsupportedOperationException(
                    "Method " + iface.getSimpleName() + "." + method.getName() + Arrays.toString(method.getParameterTypes())
                            + " is not yet implemented by ZettuceRedisConnection; use connection.execute(...)");
        });
    }

}
