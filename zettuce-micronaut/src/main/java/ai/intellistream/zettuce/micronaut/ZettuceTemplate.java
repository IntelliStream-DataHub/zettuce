package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.ValkeyRdmaPool;
import ai.intellistream.zettuce.ZettuceCodec;
import ai.intellistream.zettuce.ZettuceTypedConnection;
import ai.intellistream.zettuce.ZettuceTypedPool;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Micronaut-native high-level typed template backed by {@link ValkeyRdmaPool} and {@link ZettuceCodec}.
 * <p>
 * Provides an ergonomic {@code RedisTemplate}-style API for Micronaut applications without Spring or Netty overhead.
 *
 * @param <K> key type
 * @param <V> value type
 * @since 1.0
 */
public final class ZettuceTemplate<K, V> {

    private final ValkeyRdmaPool rawPool;
    private final ZettuceTypedPool<K, V> typedPool;

    public ZettuceTemplate(ValkeyRdmaPool pool, ZettuceCodec<K, V> codec) {
        this.rawPool = Objects.requireNonNull(pool, "pool must not be null");
        this.typedPool = pool.withCodec(Objects.requireNonNull(codec, "codec must not be null"));
    }

    /** Create a view of this template using a different {@link ZettuceCodec} (e.g. JSON, Protobuf, binary). */
    public <K2, V2> ZettuceTemplate<K2, V2> withCodec(ZettuceCodec<K2, V2> codec) {
        return new ZettuceTemplate<>(rawPool, codec);
    }

    public ValkeyRdmaPool pool() {
        return rawPool;
    }

    public ZettuceCodec<K, V> codec() {
        return typedPool.codec();
    }

    public <R> R execute(Function<ZettuceTypedConnection<K, V>, R> callback) {
        return typedPool.execute(callback);
    }

    public V get(K key) {
        return typedPool.get(key);
    }

    public V getDel(K key) {
        return typedPool.execute(c -> c.getDel(key));
    }

    public String set(K key, V value) {
        return typedPool.set(key, value);
    }

    public String set(K key, V value, Duration ttl) {
        Objects.requireNonNull(ttl, "ttl must not be null");
        return typedPool.execute(c -> c.setPx(key, Math.max(1L, ttl.toMillis()), value));
    }

    public String setEx(K key, long seconds, V value) {
        return typedPool.setEx(key, seconds, value);
    }

    public boolean setNx(K key, V value) {
        return typedPool.execute(c -> c.setNx(key, value));
    }

    public boolean setXx(K key, V value) {
        return typedPool.execute(c -> c.setXx(key, value));
    }

    @SafeVarargs
    public final long del(K... keys) {
        return typedPool.del(keys);
    }

    public boolean exists(K key) {
        return typedPool.execute(c -> c.exists(key) > 0L);
    }

    public boolean expire(K key, Duration ttl) {
        Objects.requireNonNull(ttl, "ttl must not be null");
        return typedPool.execute(c -> c.pexpire(key, Math.max(1L, ttl.toMillis())));
    }

    public long ttl(K key) {
        return typedPool.execute(c -> c.ttl(key));
    }

    public List<V> mget(List<K> keys) {
        return typedPool.mget(keys);
    }

    public String mset(Map<K, V> entries) {
        return typedPool.mset(entries);
    }

    public V hget(K key, K field) {
        return typedPool.hget(key, field);
    }

    public long hset(K key, K field, V value) {
        return typedPool.hset(key, field, value);
    }

    public Map<K, V> hgetAll(K key) {
        return typedPool.hgetAll(key);
    }

    @SafeVarargs
    public final long hdel(K key, K... fields) {
        return typedPool.execute(c -> c.hdel(key, fields));
    }

    @SafeVarargs
    public final long lpush(K key, V... values) {
        return typedPool.execute(c -> c.lpush(key, values));
    }

    @SafeVarargs
    public final long rpush(K key, V... values) {
        return typedPool.execute(c -> c.rpush(key, values));
    }

    public V lpop(K key) {
        return typedPool.execute(c -> c.lpop(key));
    }

    public V rpop(K key) {
        return typedPool.execute(c -> c.rpop(key));
    }

    public List<V> lrange(K key, long start, long stop) {
        return typedPool.execute(c -> c.lrange(key, start, stop));
    }

    @SafeVarargs
    public final long sadd(K key, V... members) {
        return typedPool.execute(c -> c.sadd(key, members));
    }

    @SafeVarargs
    public final long srem(K key, V... members) {
        return typedPool.execute(c -> c.srem(key, members));
    }

    public Set<V> smembers(K key) {
        return typedPool.execute(c -> c.smembers(key));
    }

    public boolean sismember(K key, V member) {
        return typedPool.execute(c -> c.sismember(key, member));
    }

    public long zadd(K key, double score, V member) {
        return typedPool.execute(c -> c.zadd(key, score, member));
    }

    public Double zscore(K key, V member) {
        return typedPool.execute(c -> c.zscore(key, member));
    }

    public List<V> zrange(K key, long start, long stop) {
        return typedPool.execute(c -> c.zrange(key, start, stop));
    }

    @SafeVarargs
    public final long zrem(K key, V... members) {
        return typedPool.execute(c -> c.zrem(key, members));
    }

}
