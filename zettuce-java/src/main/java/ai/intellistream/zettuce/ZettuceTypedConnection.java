/*-------------------------------------------------------------------------
 *
 * ZettuceTypedConnection.java
 *      Strongly-typed wrapper around ValkeyRdmaConnection using ZettuceCodec.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Strongly-typed connection view over {@link ValkeyRdmaConnection} parameterized by a {@link ZettuceCodec}.
 *
 * @param <K> key type
 * @param <V> value type
 * @since 1.0
 */
public final class ZettuceTypedConnection<K, V> implements AutoCloseable {

    private static final byte[] CMD_SET = ascii("SET");
    private static final byte[] CMD_DEL = ascii("DEL");
    private static final byte[] CMD_UNLINK = ascii("UNLINK");
    private static final byte[] CMD_EXISTS = ascii("EXISTS");
    private static final byte[] CMD_EXPIRE = ascii("EXPIRE");
    private static final byte[] CMD_PEXPIRE = ascii("PEXPIRE");
    private static final byte[] CMD_TTL = ascii("TTL");
    private static final byte[] CMD_PTTL = ascii("PTTL");
    private static final byte[] CMD_PERSIST = ascii("PERSIST");
    private static final byte[] CMD_GETDEL = ascii("GETDEL");
    private static final byte[] CMD_MGET = ascii("MGET");
    private static final byte[] CMD_MSET = ascii("MSET");
    private static final byte[] CMD_HGET = ascii("HGET");
    private static final byte[] CMD_HSET = ascii("HSET");
    private static final byte[] CMD_HDEL = ascii("HDEL");
    private static final byte[] CMD_HGETALL = ascii("HGETALL");
    private static final byte[] CMD_LPUSH = ascii("LPUSH");
    private static final byte[] CMD_RPUSH = ascii("RPUSH");
    private static final byte[] CMD_LPOP = ascii("LPOP");
    private static final byte[] CMD_RPOP = ascii("RPOP");
    private static final byte[] CMD_LRANGE = ascii("LRANGE");
    private static final byte[] CMD_SADD = ascii("SADD");
    private static final byte[] CMD_SREM = ascii("SREM");
    private static final byte[] CMD_SMEMBERS = ascii("SMEMBERS");
    private static final byte[] CMD_SISMEMBER = ascii("SISMEMBER");
    private static final byte[] CMD_ZADD = ascii("ZADD");
    private static final byte[] CMD_ZREM = ascii("ZREM");
    private static final byte[] CMD_ZSCORE = ascii("ZSCORE");
    private static final byte[] CMD_ZRANGE = ascii("ZRANGE");
    private static final byte[] OPT_PX = ascii("PX");
    private static final byte[] OPT_NX = ascii("NX");
    private static final byte[] OPT_XX = ascii("XX");
    private static final byte[] OPT_GET = ascii("GET");

    private final ValkeyRdmaConnection raw;
    private final ZettuceCodec<K, V> codec;

    public ZettuceTypedConnection(ValkeyRdmaConnection raw, ZettuceCodec<K, V> codec) {
        Preconditions.notNull(raw, "raw connection must not be null");
        Preconditions.notNull(codec, "codec must not be null");
        this.raw = raw;
        this.codec = codec;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    public ValkeyRdmaConnection raw() {
        return raw;
    }

    public ZettuceCodec<K, V> codec() {
        return codec;
    }

    public String ping() {
        return raw.ping();
    }

    public V get(K key) {
        byte[] bytes = raw.getBytes(codec.encodeKey(key));
        return bytes == null ? null : codec.decodeValue(bytes);
    }

    public V getDel(K key) {
        Object res = raw.executeRaw(CMD_GETDEL, codec.encodeKey(key));
        return decodeValObj(res);
    }

    public String set(K key, V value) {
        return raw.setBytes(codec.encodeKey(key), codec.encodeValue(value));
    }

    public String setEx(K key, long seconds, V value) {
        Preconditions.isTrue(seconds > 0L, "seconds must be > 0");
        if (seconds > Long.MAX_VALUE / 1000L) {
            throw new IllegalArgumentException("seconds overflows millisecond range");
        }
        return setPx(key, seconds * 1000L, value);
    }

    public String setPx(K key, long millis, V value) {
        Preconditions.isTrue(millis > 0L, "millis must be > 0");
        Object res = raw.executeRaw(CMD_SET, codec.encodeKey(key), codec.encodeValue(value), OPT_PX,
                ascii(Long.toString(millis)));
        return res == null ? null : "OK";
    }

    public boolean setNx(K key, V value) {
        Object res = raw.executeRaw(CMD_SET, codec.encodeKey(key), codec.encodeValue(value), OPT_NX);
        return res != null;
    }

    public boolean setXx(K key, V value) {
        Object res = raw.executeRaw(CMD_SET, codec.encodeKey(key), codec.encodeValue(value), OPT_XX);
        return res != null;
    }

    public V setGet(K key, V value) {
        Object res = raw.executeRaw(CMD_SET, codec.encodeKey(key), codec.encodeValue(value), OPT_GET);
        return decodeValObj(res);
    }

    public List<V> mget(List<K> keys) {
        Preconditions.notNull(keys, "keys must not be null");
        if (keys.isEmpty()) {
            return List.of();
        }
        byte[][] args = new byte[1 + keys.size()][];
        args[0] = CMD_MGET;
        for (int i = 0; i < keys.size(); i++) {
            args[i + 1] = codec.encodeKey(keys.get(i));
        }
        List<?> res = (List<?>) raw.executeRaw(args);
        List<V> out = new ArrayList<>(res.size());
        for (Object o : res) {
            out.add(decodeValObj(o));
        }
        return out;
    }

    public String mset(Map<K, V> map) {
        Preconditions.notNull(map, "map must not be null");
        if (map.isEmpty()) {
            return "OK";
        }
        byte[][] args = new byte[1 + map.size() * 2][];
        args[0] = CMD_MSET;
        int idx = 1;
        for (Map.Entry<K, V> e : map.entrySet()) {
            args[idx++] = codec.encodeKey(e.getKey());
            args[idx++] = codec.encodeValue(e.getValue());
        }
        raw.executeRaw(args);
        return "OK";
    }

    @SafeVarargs
    public final long del(K... keys) {
        Preconditions.notEmpty(keys, "keys must not be empty");
        byte[][] args = new byte[1 + keys.length][];
        args[0] = CMD_DEL;
        for (int i = 0; i < keys.length; i++) {
            args[i + 1] = codec.encodeKey(keys[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    @SafeVarargs
    public final long unlink(K... keys) {
        Preconditions.notEmpty(keys, "keys must not be empty");
        byte[][] args = new byte[1 + keys.length][];
        args[0] = CMD_UNLINK;
        for (int i = 0; i < keys.length; i++) {
            args[i + 1] = codec.encodeKey(keys[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    @SafeVarargs
    public final long exists(K... keys) {
        Preconditions.notEmpty(keys, "keys must not be empty");
        byte[][] args = new byte[1 + keys.length][];
        args[0] = CMD_EXISTS;
        for (int i = 0; i < keys.length; i++) {
            args[i + 1] = codec.encodeKey(keys[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    public boolean expire(K key, long seconds) {
        return ((Number) raw.executeRaw(CMD_EXPIRE, codec.encodeKey(key), ascii(Long.toString(seconds)))).longValue() == 1L;
    }

    public boolean pexpire(K key, long millis) {
        return ((Number) raw.executeRaw(CMD_PEXPIRE, codec.encodeKey(key), ascii(Long.toString(millis)))).longValue() == 1L;
    }

    public long ttl(K key) {
        return ((Number) raw.executeRaw(CMD_TTL, codec.encodeKey(key))).longValue();
    }

    public long pttl(K key) {
        return ((Number) raw.executeRaw(CMD_PTTL, codec.encodeKey(key))).longValue();
    }

    public boolean persist(K key) {
        return ((Number) raw.executeRaw(CMD_PERSIST, codec.encodeKey(key))).longValue() == 1L;
    }

    /* ---- Hashes ---- */

    public long hset(K key, K field, V value) {
        return ((Number) raw.executeRaw(CMD_HSET, codec.encodeKey(key), codec.encodeKey(field),
                codec.encodeValue(value))).longValue();
    }

    public V hget(K key, K field) {
        return decodeValObj(raw.executeRaw(CMD_HGET, codec.encodeKey(key), codec.encodeKey(field)));
    }

    @SafeVarargs
    public final long hdel(K key, K... fields) {
        Preconditions.notEmpty(fields, "fields must not be empty");
        byte[][] args = new byte[2 + fields.length][];
        args[0] = CMD_HDEL;
        args[1] = codec.encodeKey(key);
        for (int i = 0; i < fields.length; i++) {
            args[i + 2] = codec.encodeKey(fields[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    /**
     * Fetch all fields and values of a hash.
     * <p>
     * Note: when using {@link ZettuceCodec.ByteArrayCodec}, the returned {@link Map} uses array identity equality;
     * iterate {@code entrySet()} or wrap keys in {@link java.nio.ByteBuffer} for content-based lookups.
     */
    public Map<K, V> hgetAll(K key) {
        Object res = raw.executeRaw(CMD_HGETALL, codec.encodeKey(key));
        if (res instanceof Map<?, ?> m) {
            Map<K, V> out = new LinkedHashMap<>(m.size());
            for (Map.Entry<?, ?> e : m.entrySet()) {
                out.put(decodeKeyObj(e.getKey()), decodeValObj(e.getValue()));
            }
            return out;
        }
        if (res instanceof List<?> list) {
            Map<K, V> out = new LinkedHashMap<>(list.size() / 2);
            for (int i = 0; i + 1 < list.size(); i += 2) {
                out.put(decodeKeyObj(list.get(i)), decodeValObj(list.get(i + 1)));
            }
            return out;
        }
        return Map.of();
    }

    /* ---- Lists ---- */

    @SafeVarargs
    public final long lpush(K key, V... values) {
        return pushList(CMD_LPUSH, key, values);
    }

    @SafeVarargs
    public final long rpush(K key, V... values) {
        return pushList(CMD_RPUSH, key, values);
    }

    @SafeVarargs
    private long pushList(byte[] cmd, K key, V... values) {
        Preconditions.notEmpty(values, "values must not be empty");
        byte[][] args = new byte[2 + values.length][];
        args[0] = cmd;
        args[1] = codec.encodeKey(key);
        for (int i = 0; i < values.length; i++) {
            args[i + 2] = codec.encodeValue(values[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    public V lpop(K key) {
        return decodeValObj(raw.executeRaw(CMD_LPOP, codec.encodeKey(key)));
    }

    public V rpop(K key) {
        return decodeValObj(raw.executeRaw(CMD_RPOP, codec.encodeKey(key)));
    }

    public List<V> lrange(K key, long start, long stop) {
        List<?> res = (List<?>) raw.executeRaw(CMD_LRANGE, codec.encodeKey(key),
                ascii(Long.toString(start)), ascii(Long.toString(stop)));
        List<V> out = new ArrayList<>(res.size());
        for (Object o : res) {
            out.add(decodeValObj(o));
        }
        return out;
    }

    /* ---- Sets ---- */

    @SafeVarargs
    public final long sadd(K key, V... members) {
        Preconditions.notEmpty(members, "members must not be empty");
        byte[][] args = new byte[2 + members.length][];
        args[0] = CMD_SADD;
        args[1] = codec.encodeKey(key);
        for (int i = 0; i < members.length; i++) {
            args[i + 2] = codec.encodeValue(members[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    @SafeVarargs
    public final long srem(K key, V... members) {
        Preconditions.notEmpty(members, "members must not be empty");
        byte[][] args = new byte[2 + members.length][];
        args[0] = CMD_SREM;
        args[1] = codec.encodeKey(key);
        for (int i = 0; i < members.length; i++) {
            args[i + 2] = codec.encodeValue(members[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    /**
     * Fetch all members of a set.
     * <p>
     * Note: when using {@link ZettuceCodec.ByteArrayCodec}, {@code Set<byte[]>} uses array identity equality.
     */
    public Set<V> smembers(K key) {
        List<?> res = (List<?>) raw.executeRaw(CMD_SMEMBERS, codec.encodeKey(key));
        Set<V> out = new LinkedHashSet<>(res.size());
        for (Object o : res) {
            out.add(decodeValObj(o));
        }
        return out;
    }

    public boolean sismember(K key, V member) {
        return ((Number) raw.executeRaw(CMD_SISMEMBER, codec.encodeKey(key), codec.encodeValue(member))).longValue() == 1L;
    }

    /* ---- Sorted Sets ---- */

    public long zadd(K key, double score, V member) {
        return ((Number) raw.executeRaw(CMD_ZADD, codec.encodeKey(key), ascii(Double.toString(score)),
                codec.encodeValue(member))).longValue();
    }

    @SafeVarargs
    public final long zrem(K key, V... members) {
        Preconditions.notEmpty(members, "members must not be empty");
        byte[][] args = new byte[2 + members.length][];
        args[0] = CMD_ZREM;
        args[1] = codec.encodeKey(key);
        for (int i = 0; i < members.length; i++) {
            args[i + 2] = codec.encodeValue(members[i]);
        }
        return ((Number) raw.executeRaw(args)).longValue();
    }

    public Double zscore(K key, V member) {
        Object res = raw.executeRaw(CMD_ZSCORE, codec.encodeKey(key), codec.encodeValue(member));
        return res == null ? null : ValkeyRdmaConnection.parseDoubleVal(res);
    }

    public List<V> zrange(K key, long start, long stop) {
        List<?> res = (List<?>) raw.executeRaw(CMD_ZRANGE, codec.encodeKey(key),
                ascii(Long.toString(start)), ascii(Long.toString(stop)));
        List<V> out = new ArrayList<>(res.size());
        for (Object o : res) {
            out.add(decodeValObj(o));
        }
        return out;
    }

    private K decodeKeyObj(Object o) {
        if (o == null) {
            return null;
        }
        if (o instanceof byte[] b) {
            return codec.decodeKey(b);
        }
        return codec.decodeKey(o.toString().getBytes(StandardCharsets.UTF_8));
    }

    private V decodeValObj(Object o) {
        if (o == null) {
            return null;
        }
        if (o instanceof byte[] b) {
            return codec.decodeValue(b);
        }
        return codec.decodeValue(o.toString().getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        raw.close();
    }

}
