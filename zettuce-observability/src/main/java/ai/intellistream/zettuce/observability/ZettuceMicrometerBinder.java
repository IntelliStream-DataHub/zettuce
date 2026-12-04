package ai.intellistream.zettuce.observability;

import ai.intellistream.zettuce.CommandListener;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import ai.intellistream.zettuce.ZettuceClientCache;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Micrometer {@link MeterBinder} and {@link CommandListener} for Zettuce.
 * <p>
 * Records per-command {@code zettuce.command.duration} {@link Timer} metrics (tagged with {@code command},
 * {@code outcome}, {@code transport}, {@code host}, {@code port}, and {@code batch}) and exposes gauges/counters for
 * {@link ValkeyRdmaPool} and {@link ZettuceClientCache} instances.
 *
 * @since 1.0
 */
public final class ZettuceMicrometerBinder implements MeterBinder, CommandListener {

    private record NamedPool(String name, ValkeyRdmaPool pool) {
    }

    private record NamedCache(String name, ZettuceClientCache<?, ?> cache) {
    }

    private final Tags commonTags;
    private final CopyOnWriteArrayList<NamedPool> pools = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<NamedCache> caches = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<MeterRegistry> registries = new CopyOnWriteArrayList<>();

    public ZettuceMicrometerBinder() {
        this(Tags.empty());
    }

    public ZettuceMicrometerBinder(Iterable<Tag> commonTags) {
        this.commonTags = commonTags == null ? Tags.empty() : Tags.of(commonTags);
    }

    /** Register a {@link ValkeyRdmaPool} whose active/idle/borrowed/evicted/timeout gauges should be exported. */
    public ZettuceMicrometerBinder bindPool(String poolName, ValkeyRdmaPool pool) {
        Objects.requireNonNull(poolName, "poolName must not be null");
        Objects.requireNonNull(pool, "pool must not be null");
        NamedPool entry = new NamedPool(poolName, pool);
        pools.add(entry);
        for (MeterRegistry reg : registries) {
            registerPoolMeters(reg, entry);
        }
        return this;
    }

    /** Register a {@link ZettuceClientCache} whose size/hit/miss/invalidation/flush metrics should be exported. */
    public ZettuceMicrometerBinder bindClientCache(String cacheName, ZettuceClientCache<?, ?> cache) {
        Objects.requireNonNull(cacheName, "cacheName must not be null");
        Objects.requireNonNull(cache, "cache must not be null");
        NamedCache entry = new NamedCache(cacheName, cache);
        caches.add(entry);
        for (MeterRegistry reg : registries) {
            registerCacheMeters(reg, entry);
        }
        return this;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry must not be null");
        if (!registries.contains(registry)) {
            registries.add(registry);
        }
        for (NamedPool p : pools) {
            registerPoolMeters(registry, p);
        }
        for (NamedCache c : caches) {
            registerCacheMeters(registry, c);
        }
    }

    @Override
    public void onCommandSuccess(CommandContext context, Object token, long durationNanos) {
        record(context, durationNanos, "success");
    }

    @Override
    public void onCommandError(CommandContext context, Object token, long durationNanos, Throwable error) {
        record(context, durationNanos, "error");
    }

    private void record(CommandContext ctx, long durationNanos, String outcome) {
        if (registries.isEmpty() || ctx == null) {
            return;
        }
        String cmd = ctx.command() != null ? ctx.command().toUpperCase(Locale.ROOT) : "UNKNOWN";
        String host = ctx.host() != null ? ctx.host() : "unknown";
        String transport = ctx.transport() != null ? ctx.transport().name() : "UNKNOWN";
        long clamped = Math.max(0L, durationNanos);
        for (MeterRegistry reg : registries) {
            Timer timer = Timer.builder("zettuce.command.duration")
                    .description("Valkey command execution latency recorded by Zettuce")
                    .tags(commonTags)
                    .tag("command", cmd)
                    .tag("outcome", outcome)
                    .tag("transport", transport)
                    .tag("host", host)
                    .tag("port", Integer.toString(ctx.port()))
                    .tag("batch", Boolean.toString(ctx.batch()))
                    .register(reg);
            timer.record(clamped, TimeUnit.NANOSECONDS);
        }
    }

    private void registerPoolMeters(MeterRegistry reg, NamedPool entry) {
        Tags tags = commonTags.and("pool", entry.name());
        ValkeyRdmaPool pool = entry.pool();
        Gauge.builder("zettuce.pool.active", pool, p -> p.metrics().active())
                .description("Currently borrowed connections in the Zettuce pool")
                .tags(tags)
                .register(reg);
        Gauge.builder("zettuce.pool.idle", pool, p -> p.metrics().idle())
                .description("Currently idle connections in the Zettuce pool")
                .tags(tags)
                .register(reg);
        Gauge.builder("zettuce.pool.max", pool, p -> p.metrics().maxTotal())
                .description("Maximum connection capacity of the Zettuce pool")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.pool.borrowed", pool, p -> (double) p.metrics().borrowedTotal())
                .description("Total connections borrowed from the Zettuce pool")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.pool.evicted", pool, p -> (double) p.metrics().evictedTotal())
                .description("Total connections evicted from the Zettuce pool")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.pool.timeouts", pool, p -> (double) p.metrics().timeoutsTotal())
                .description("Total borrow timeout failures in the Zettuce pool")
                .tags(tags)
                .register(reg);
    }

    private void registerCacheMeters(MeterRegistry reg, NamedCache entry) {
        Tags tags = commonTags.and("cache", entry.name());
        ZettuceClientCache<?, ?> cache = entry.cache();
        Gauge.builder("zettuce.cache.size", cache, ZettuceClientCache::size)
                .description("Current entries stored in the Zettuce RESP3 client-side cache")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.cache.hits", cache, c -> (double) c.stats().hits())
                .description("Total local cache hits")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.cache.misses", cache, c -> (double) c.stats().misses())
                .description("Total local cache misses")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.cache.invalidations", cache, c -> (double) c.stats().invalidations())
                .description("Total RESP3 server invalidations received")
                .tags(tags)
                .register(reg);
        FunctionCounter.builder("zettuce.cache.disconnect_flushes", cache, c -> (double) c.stats().disconnectFlushes())
                .description("Total full cache flushes triggered by tracking connection disconnects")
                .tags(tags)
                .register(reg);
    }

}
