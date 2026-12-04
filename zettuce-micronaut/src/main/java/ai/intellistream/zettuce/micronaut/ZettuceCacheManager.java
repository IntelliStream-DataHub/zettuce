package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.ValkeyRdmaPool;
import io.micronaut.cache.CacheConfiguration;
import io.micronaut.cache.DynamicCacheManager;
import io.micronaut.cache.SyncCache;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.convert.ConversionService;
import jakarta.inject.Singleton;
import java.io.ObjectInputFilter;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Micronaut {@link DynamicCacheManager} creating Valkey-backed {@link ZettuceSyncCache} instances on demand for
 * {@code @Cacheable}, {@code @CachePut}, and {@code @CacheInvalidate} via Micronaut's {@code DefaultCacheManager}.
 *
 * @since 1.0
 */
@Singleton
@Requires(beans = ValkeyRdmaPool.class)
public final class ZettuceCacheManager implements DynamicCacheManager<ValkeyRdmaPool> {

    private final ValkeyRdmaPool pool;
    private final ZettuceConfiguration configuration;
    private final ConversionService conversionService;
    private final ObjectInputFilter deserializationFilter;
    private final Map<String, CacheConfiguration> cacheConfigs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ZettuceSyncCache> caches = new ConcurrentHashMap<>();

    public ZettuceCacheManager(
            ValkeyRdmaPool pool,
            ZettuceConfiguration configuration,
            ConversionService conversionService,
            List<CacheConfiguration> configurations) {
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.configuration = Objects.requireNonNull(configuration, "configuration must not be null");
        this.conversionService = conversionService != null ? conversionService : ConversionService.SHARED;
        String filterPattern = configuration.getCacheDeserializationFilter();
        this.deserializationFilter = ObjectInputFilter.Config.createFilter(
                (filterPattern != null && !filterPattern.isBlank())
                        ? filterPattern
                        : ZettuceSyncCache.DEFAULT_DESERIALIZATION_FILTER);
        if (configurations != null) {
            for (CacheConfiguration cfg : configurations) {
                if (cfg != null && cfg.getCacheName() != null) {
                    cacheConfigs.put(cfg.getCacheName(), cfg);
                }
            }
        }
    }

    public Set<String> getCacheNames() {
        return Collections.unmodifiableSet(caches.keySet());
    }

    @Override
    public SyncCache<ValkeyRdmaPool> getCache(String name) {
        Objects.requireNonNull(name, "cache name must not be null");
        return caches.computeIfAbsent(name, n -> {
            CacheConfiguration cfg = cacheConfigs.get(n);
            Duration ttl = (cfg != null && cfg.getExpireAfterWrite().isPresent())
                    ? cfg.getExpireAfterWrite().get()
                    : configuration.getCacheTtl();
            return new ZettuceSyncCache(n, configuration.getCacheKeyPrefix(), pool, ttl, conversionService, deserializationFilter);
        });
    }

}
