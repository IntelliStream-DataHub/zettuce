package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.ValkeyRdmaPool;
import io.micronaut.cache.AsyncCache;
import io.micronaut.core.type.Argument;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Micronaut {@link AsyncCache} backed by {@link ZettuceSyncCache}, executing I/O on Zettuce's non-pinning platform
 * blocking executor via {@link ValkeyRdmaPool#executeAsync} so Micronaut's Netty event loop is never blocked.
 *
 * @since 1.0
 */
public final class ZettuceAsyncCache implements AsyncCache<ValkeyRdmaPool> {

    private final ZettuceSyncCache sync;

    ZettuceAsyncCache(ZettuceSyncCache sync) {
        this.sync = Objects.requireNonNull(sync, "sync cache must not be null");
    }

    @Override
    public String getName() {
        return sync.getName();
    }

    @Override
    public ValkeyRdmaPool getNativeCache() {
        return sync.getNativeCache();
    }

    @Override
    public <T> CompletableFuture<Optional<T>> get(Object key, Argument<T> requiredType) {
        Objects.requireNonNull(key, "key must not be null");
        return sync.getNativeCache().executeAsync(c -> sync.getOn(c, key, requiredType));
    }

    @Override
    public <T> CompletableFuture<T> get(Object key, Argument<T> requiredType, Supplier<T> supplier) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(supplier, "supplier must not be null");
        return get(key, requiredType).thenCompose(existing -> {
            if (existing.isPresent()) {
                return CompletableFuture.completedFuture(existing.get());
            }
            T computed = supplier.get();
            if (computed == null) {
                return CompletableFuture.completedFuture(null);
            }
            return put(key, computed).thenApply(ignored -> computed);
        });
    }

    @Override
    public <T> CompletableFuture<Optional<T>> putIfAbsent(Object key, T value) {
        Objects.requireNonNull(key, "key must not be null");
        return sync.getNativeCache().executeAsync(c -> sync.putIfAbsentOn(c, key, value));
    }

    @Override
    public CompletableFuture<Boolean> put(Object key, Object value) {
        Objects.requireNonNull(key, "key must not be null");
        return sync.getNativeCache().executeAsync(c -> {
            sync.putOn(c, key, value);
            return Boolean.TRUE;
        });
    }

    @Override
    public CompletableFuture<Boolean> invalidate(Object key) {
        Objects.requireNonNull(key, "key must not be null");
        return sync.getNativeCache().executeAsync(c -> {
            sync.invalidateOn(c, key);
            return Boolean.TRUE;
        });
    }

    @Override
    public CompletableFuture<Boolean> invalidateAll() {
        return sync.getNativeCache().executeAsync(c -> {
            sync.invalidateAllOn(c);
            return Boolean.TRUE;
        });
    }

}
