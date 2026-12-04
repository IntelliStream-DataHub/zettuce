/*-------------------------------------------------------------------------
 *
 * ZettuceTypedPool.java
 *      Thread-safe strongly-typed pool wrapper backed by ValkeyRdmaPool + ZettuceCodec.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Thread-safe typed pool wrapping a {@link ValkeyRdmaPool} with a pluggable {@link ZettuceCodec}.
 *
 * @param <K> key type
 * @param <V> value type
 * @since 1.0
 */
public final class ZettuceTypedPool<K, V> implements AutoCloseable {

    private final ValkeyRdmaPool rawPool;
    private final ZettuceCodec<K, V> codec;
    private final boolean ownsPool;

    public ZettuceTypedPool(ValkeyRdmaPool rawPool, ZettuceCodec<K, V> codec) {
        this(rawPool, codec, true);
    }

    public ZettuceTypedPool(ValkeyRdmaPool rawPool, ZettuceCodec<K, V> codec, boolean ownsPool) {
        Preconditions.notNull(rawPool, "rawPool must not be null");
        Preconditions.notNull(codec, "codec must not be null");
        this.rawPool = rawPool;
        this.codec = codec;
        this.ownsPool = ownsPool;
    }

    public ValkeyRdmaPool rawPool() {
        return rawPool;
    }

    public ZettuceCodec<K, V> codec() {
        return codec;
    }

    /** Borrow a typed single-use connection lease (try-with-resources returns it to the pool). */
    public ZettuceTypedConnection<K, V> borrow() {
        return new ZettuceTypedConnection<>(rawPool.borrow(), codec);
    }

    /** Execute a lambda with a borrowed {@link ZettuceTypedConnection}, automatically releasing it. */
    public <R> R execute(Function<ZettuceTypedConnection<K, V>, R> action) {
        try (ZettuceTypedConnection<K, V> c = borrow()) {
            return action.apply(c);
        }
    }

    public V get(K key) {
        return execute(c -> c.get(key));
    }

    public String set(K key, V value) {
        return execute(c -> c.set(key, value));
    }

    public String setEx(K key, long seconds, V value) {
        return execute(c -> c.setEx(key, seconds, value));
    }

    public String setPx(K key, long millis, V value) {
        return execute(c -> c.setPx(key, millis, value));
    }

    public boolean setNx(K key, V value) {
        return execute(c -> c.setNx(key, value));
    }

    public List<V> mget(List<K> keys) {
        return execute(c -> c.mget(keys));
    }

    public String mset(Map<K, V> map) {
        return execute(c -> c.mset(map));
    }

    @SafeVarargs
    public final long del(K... keys) {
        return execute(c -> c.del(keys));
    }

    public long hset(K key, K field, V value) {
        return execute(c -> c.hset(key, field, value));
    }

    public V hget(K key, K field) {
        return execute(c -> c.hget(key, field));
    }

    public Map<K, V> hgetAll(K key) {
        return execute(c -> c.hgetAll(key));
    }

    public Set<V> smembers(K key) {
        return execute(c -> c.smembers(key));
    }

    public List<V> lrange(K key, long start, long stop) {
        return execute(c -> c.lrange(key, start, stop));
    }

    @Override
    public void close() {
        if (ownsPool) {
            rawPool.close();
        }
    }

}
