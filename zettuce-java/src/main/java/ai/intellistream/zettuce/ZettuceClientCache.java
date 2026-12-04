/*-------------------------------------------------------------------------
 *
 * ZettuceClientCache.java
 *      Thread-safe RESP3 CLIENT TRACKING client-side caching helper.
 *
 * BIG PICTURE
 * -----------
 * Maintains a bounded local in-memory cache synchronized with Valkey via a
 * dedicated RESP3 tracking connection (`HELLO 3` + `CLIENT TRACKING ON BCAST`).
 * Cache hits complete lock-free in ~50-100 ns without touching the network.
 *
 * SAFETY & LINEARIZABILITY INVARIANTS
 * -----------------------------------
 * 1. Disconnect-Flush & Heartbeat Invariant: the tracking connection performs
 *    periodic application-level `PING` heartbeats (`sendPing()` + `PONG` read
 *    through `pollPush()` so interleaved invalidation pushes are NEVER lost),
 *    detecting silent RDMA QP or TCP/NAT blackholes within `heartbeatInterval +
 *    heartbeatTimeout`. The instant EOF, error, or heartbeat timeout occurs,
 *    `trackingActive` is cleared and the ENTIRE local cache is flushed under
 *    `flushLock.writeLock()`. While disconnected, `get()` bypasses the local
 *    cache and reads directly from Valkey.
 * 2. Race-Free Population Guard: before loading on a cache miss, `get()`
 *    captures `(flushEpoch, stripeEpoch[stripe])`. Before inserting the loaded
 *    value, it re-checks both epochs under `flushLock.readLock()` +
 *    `stripeLocks[stripe]`. Any concurrent invalidation or flush bumps the
 *    epoch and aborts the stale insert.
 * 3. Prefix Safety: when `BCAST PREFIX` filters are configured, only keys
 *    matching at least one tracked prefix are eligible for local caching.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Thread-safe, bounded client-side cache backed by Valkey RESP3 {@code CLIENT TRACKING} push invalidations.
 *
 * @param <K> logical key type
 * @param <V> cached value type
 * @since 1.0
 */
public final class ZettuceClientCache<K, V> implements AutoCloseable {

    private static final int STRIPE_COUNT = 64;
    private static final int STRIPE_MASK = STRIPE_COUNT - 1;
    private static final int POLL_TIMEOUT_MS = 100;

    /** Configuration for {@link ZettuceClientCache}. */
    public static final class Config {

        private final int maxEntries;
        private final Duration ttl;
        private final List<String> prefixes;
        private final boolean cacheNulls;
        private final Duration reconnectDelay;
        private final Duration heartbeatInterval;
        private final Duration heartbeatTimeout;

        private Config(Builder b) {
            this.maxEntries = b.maxEntries;
            this.ttl = b.ttl;
            this.prefixes = List.copyOf(b.prefixes);
            this.cacheNulls = b.cacheNulls;
            this.reconnectDelay = b.reconnectDelay;
            this.heartbeatInterval = b.heartbeatInterval;
            this.heartbeatTimeout = b.heartbeatTimeout;
        }

        public static Config defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public int maxEntries() {
            return maxEntries;
        }

        public Duration ttl() {
            return ttl;
        }

        public List<String> prefixes() {
            return prefixes;
        }

        public boolean cacheNulls() {
            return cacheNulls;
        }

        public Duration reconnectDelay() {
            return reconnectDelay;
        }

        public Duration heartbeatInterval() {
            return heartbeatInterval;
        }

        public Duration heartbeatTimeout() {
            return heartbeatTimeout;
        }

        public static final class Builder {

            private int maxEntries = 10_000;
            private Duration ttl = Duration.ZERO;
            private List<String> prefixes = List.of();
            private boolean cacheNulls = false;
            private Duration reconnectDelay = Duration.ofMillis(100);
            private Duration heartbeatInterval = Duration.ofSeconds(5);
            private Duration heartbeatTimeout = Duration.ofSeconds(2);

            private Builder() {
            }

            public Builder maxEntries(int maxEntries) {
                Preconditions.isTrue(maxEntries >= 1, "maxEntries must be >= 1");
                this.maxEntries = maxEntries;
                return this;
            }

            /** Local TTL cap (Duration.ZERO disables time-based expiry and relies solely on server invalidations). */
            public Builder ttl(Duration ttl) {
                Preconditions.notNull(ttl, "ttl must not be null");
                Preconditions.isTrue(!ttl.isNegative(), "ttl must not be negative");
                this.ttl = ttl;
                return this;
            }

            /** Track only keys starting with one of the specified BCAST prefixes (empty = track all keys). */
            public Builder prefixes(String... prefixes) {
                Preconditions.notNull(prefixes, "prefixes must not be null");
                List<String> list = new ArrayList<>(prefixes.length);
                for (String p : prefixes) {
                    Preconditions.notNull(p, "prefix must not be null");
                    list.add(p);
                }
                this.prefixes = list;
                return this;
            }

            public Builder prefixes(List<String> prefixes) {
                Preconditions.notNull(prefixes, "prefixes must not be null");
                for (String p : prefixes) {
                    Preconditions.notNull(p, "prefix must not be null");
                }
                this.prefixes = List.copyOf(prefixes);
                return this;
            }

            /** Whether to cache missing ({@code null}) values locally until invalidated. */
            public Builder cacheNulls(boolean cacheNulls) {
                this.cacheNulls = cacheNulls;
                return this;
            }

            public Builder reconnectDelay(Duration reconnectDelay) {
                Preconditions.notNull(reconnectDelay, "reconnectDelay must not be null");
                Preconditions.isTrue(!reconnectDelay.isNegative(), "reconnectDelay must not be negative");
                this.reconnectDelay = reconnectDelay;
                return this;
            }

            /**
             * Periodic application-level PING heartbeat interval on the tracking connection (default 5s; Duration.ZERO
             * disables). Detects silent RDMA QP or TCP/NAT blackholes without discarding push invalidations.
             */
            public Builder heartbeatInterval(Duration heartbeatInterval) {
                Preconditions.notNull(heartbeatInterval, "heartbeatInterval must not be null");
                Preconditions.isTrue(!heartbeatInterval.isNegative(), "heartbeatInterval must not be negative");
                this.heartbeatInterval = heartbeatInterval;
                return this;
            }

            /** Max time to wait for a heartbeat PONG before flushing the cache and reconnecting (default 2s). */
            public Builder heartbeatTimeout(Duration heartbeatTimeout) {
                Preconditions.notNull(heartbeatTimeout, "heartbeatTimeout must not be null");
                Preconditions.isTrue(!heartbeatTimeout.isNegative() && !heartbeatTimeout.isZero(),
                        "heartbeatTimeout must be positive");
                this.heartbeatTimeout = heartbeatTimeout;
                return this;
            }

            public Config build() {
                return new Config(this);
            }

        }

    }

    /** Point-in-time client-side cache observability metrics. */
    public record Stats(
            long hits,
            long misses,
            long invalidations,
            long flushes,
            long disconnectFlushes,
            long size,
            boolean trackingActive) {
    }

    private record CacheEntry<V>(V value, boolean hasExpiry, long expiresAtNanos) {

        boolean isExpired(long nowNanos) {
            return hasExpiry && (nowNanos - expiresAtNanos) >= 0L;
        }

    }

    private final String host;
    private final int port;
    private final RdmaConnectionOptions trackingOptions;
    private final Config config;
    private final Function<K, String> keyEncoder;
    private final Function<K, V> loader;
    private final UnaryOperator<V> onStoreCopy;
    private final UnaryOperator<V> onReadCopy;
    private final long ttlNanos;

    private final ConcurrentHashMap<String, CacheEntry<V>> entries = new ConcurrentHashMap<>();
    /** Bounded O(1) insertion-order set (leaf lock `orderLock`, never held during lock-free hits or I/O). */
    private final Object orderLock = new Object();
    private final LinkedHashSet<String> insertionOrder = new LinkedHashSet<>();
    private final ReentrantReadWriteLock flushLock = new ReentrantReadWriteLock();
    private final Object[] stripeLocks = new Object[STRIPE_COUNT];
    private final AtomicLongArray stripeEpoch = new AtomicLongArray(STRIPE_COUNT);
    private final AtomicLong flushEpoch = new AtomicLong(1L);

    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder invalidations = new LongAdder();
    private final LongAdder flushes = new LongAdder();
    private final LongAdder disconnectFlushes = new LongAdder();

    private volatile boolean trackingActive;
    private volatile long trackingClientId = -1L;
    private volatile boolean closed;
    private final Object connLock = new Object();
    private volatile ValkeyRdmaConnection trackingConn;
    private final Thread trackerThread;

    private ZettuceClientCache(
            String host,
            int port,
            RdmaConnectionOptions options,
            Function<K, String> keyEncoder,
            Function<K, V> loader,
            UnaryOperator<V> onStoreCopy,
            UnaryOperator<V> onReadCopy,
            Config config) {
        Preconditions.notEmpty(host, "host must not be empty");
        Preconditions.notNull(options, "options must not be null");
        Preconditions.notNull(keyEncoder, "keyEncoder must not be null");
        Preconditions.notNull(loader, "loader must not be null");
        Preconditions.notNull(config, "config must not be null");

        this.host = host;
        this.port = port;
        // Dedicated RESP3 tracking connection without CommandListener noise and with bounded ioTimeout so
        // mid-frame stalls on the pure-Java fallback cannot exceed heartbeatTimeout.
        RdmaConnectionOptions.Builder tb = options.toBuilder().respVersion(3).commandListener(null);
        if (!config.heartbeatInterval().isZero()) {
            Duration curIo = options.getIoTimeout();
            Duration hbCap = config.heartbeatTimeout();
            if (curIo == null || curIo.isZero() || curIo.compareTo(hbCap) > 0) {
                tb.ioTimeout(hbCap);
            }
        }
        this.trackingOptions = tb.build();
        this.keyEncoder = keyEncoder;
        this.loader = loader;
        this.onStoreCopy = onStoreCopy != null ? onStoreCopy : UnaryOperator.identity();
        this.onReadCopy = onReadCopy != null ? onReadCopy : UnaryOperator.identity();
        this.config = config;
        this.ttlNanos = config.ttl().isZero() ? 0L : config.ttl().toNanos();
        for (int i = 0; i < STRIPE_COUNT; i++) {
            stripeLocks[i] = new Object();
        }

        // Establish initial RESP3 tracking session synchronously so trackingActive is true on return.
        ValkeyRdmaConnection initialConn = openTrackingConnection();
        synchronized (connLock) {
            this.trackingConn = initialConn;
        }
        this.trackingActive = true;

        this.trackerThread = new Thread(this::trackerLoop, "zettuce-client-cache-" + host + ":" + port);
        this.trackerThread.setDaemon(true);
        this.trackerThread.start();
    }

    /**
     * Create a generic client-side cache with custom key encoder and miss loader.
     * Mutable {@link ByteBuffer} values are returned as read-only duplicates preserving byte order
     * (on both tracked and bypassed reads), and {@code byte[]} values are defensively cloned.
     */
    public static <K, V> ZettuceClientCache<K, V> create(
            String host,
            int port,
            RdmaConnectionOptions options,
            Function<K, String> keyEncoder,
            Function<K, V> loader,
            Config config) {
        return new ZettuceClientCache<>(host, port, options, keyEncoder, loader,
                ZettuceClientCache::defensiveStoreCopy, ZettuceClientCache::defensiveReadCopy, config);
    }

    /** Create a String key/value client-side cache loading misses through a {@link ValkeyRdmaPool}. */
    public static ZettuceClientCache<String, String> forStrings(
            ValkeyRdmaPool pool,
            String host,
            int port,
            RdmaConnectionOptions options,
            Config config) {
        Preconditions.notNull(pool, "pool must not be null");
        return new ZettuceClientCache<>(host, port, options, Function.identity(), k -> {
            try (ValkeyRdmaConnection c = pool.borrow()) {
                return c.get(k);
            }
        }, UnaryOperator.identity(), UnaryOperator.identity(), config);
    }

    /** Create a String key/value client-side cache loading misses through a {@link ValkeyRdmaPool} with default config. */
    public static ZettuceClientCache<String, String> forStrings(
            ValkeyRdmaPool pool,
            String host,
            int port,
            RdmaConnectionOptions options) {
        return forStrings(pool, host, port, options, Config.defaults());
    }

    /**
     * Create a typed client-side cache backed by a {@link ZettuceTypedPool} whose encoded keys are valid UTF-8 strings.
     * Non-UTF-8 binary keys are rejected with {@link IllegalArgumentException} to prevent lossy U+FFFD key collisions.
     * Mutable {@link ByteBuffer} values are returned as read-only duplicates preserving byte order
     * (on both tracked and bypassed reads), and {@code byte[]} values are defensively cloned.
     */
    public static <K, V> ZettuceClientCache<K, V> forTyped(
            ZettuceTypedPool<K, V> pool,
            String host,
            int port,
            RdmaConnectionOptions options,
            Config config) {
        Preconditions.notNull(pool, "pool must not be null");
        ZettuceCodec<K, V> codec = pool.codec();
        return new ZettuceClientCache<>(host, port, options,
                k -> strictUtf8Key(codec.encodeKey(k)),
                pool::get,
                ZettuceClientCache::defensiveStoreCopy,
                ZettuceClientCache::defensiveReadCopy,
                config);
    }

    private static String strictUtf8Key(byte[] keyBytes) {
        Preconditions.notNull(keyBytes, "encoded key must not be null");
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(keyBytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(
                    "ZettuceClientCache.forTyped requires valid UTF-8 encoded keys", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <V> V defensiveStoreCopy(V value) {
        if (value instanceof byte[] arr) {
            return (V) arr.clone();
        }
        if (value instanceof ByteBuffer bb) {
            ByteBuffer dup = bb.duplicate();
            byte[] copy = new byte[dup.remaining()];
            dup.get(copy);
            return (V) ByteBuffer.wrap(copy).order(bb.order());
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    private static <V> V defensiveReadCopy(V value) {
        if (value instanceof byte[] arr) {
            return (V) arr.clone();
        }
        if (value instanceof ByteBuffer bb) {
            return (V) bb.duplicate().asReadOnlyBuffer().order(bb.order());
        }
        return value;
    }

    private ValkeyRdmaConnection openTrackingConnection() {
        ValkeyRdmaConnection conn = ValkeyRdmaClient.create(host, port, trackingOptions).connect();
        try {
            conn.setAutoReconnect(false);
            Object idObj = conn.execute("CLIENT", "ID");
            if (idObj instanceof Number n) {
                this.trackingClientId = n.longValue();
            }
            List<String> args = new ArrayList<>(4 + config.prefixes().size() * 2);
            args.add("CLIENT");
            args.add("TRACKING");
            args.add("ON");
            args.add("BCAST");
            for (String p : config.prefixes()) {
                args.add("PREFIX");
                args.add(p);
            }
            conn.execute(args.toArray(String[]::new));
            return conn;
        } catch (RuntimeException e) {
            try {
                conn.close();
            } catch (RuntimeException ignored) {
            }
            throw e;
        }
    }

    private static int stripeFor(String key) {
        int h = key.hashCode();
        return (h ^ (h >>> 16)) & STRIPE_MASK;
    }

    private boolean matchesTrackedPrefix(String wireKey) {
        List<String> prefixes = config.prefixes();
        if (prefixes.isEmpty()) {
            return true;
        }
        for (int i = 0; i < prefixes.size(); i++) {
            if (wireKey.startsWith(prefixes.get(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Fetch a value from the local cache if tracked and present, or load from Valkey on miss.
     * While the tracking connection is disconnected, always bypasses the local cache and reads directly from Valkey.
     */
    public V get(K key) {
        Preconditions.notNull(key, "key must not be null");
        if (closed) {
            throw new RdmaException("ZettuceClientCache is closed");
        }
        String wireKey = keyEncoder.apply(key);
        boolean eligible = trackingActive && matchesTrackedPrefix(wireKey);
        if (eligible) {
            CacheEntry<V> cached = entries.get(wireKey);
            if (cached != null) {
                if (!cached.isExpired(System.nanoTime())) {
                    hits.increment();
                    return onReadCopy.apply(cached.value());
                }
                // Perform both removals inside orderLock so a concurrent reload cannot lose its order node.
                synchronized (orderLock) {
                    if (entries.remove(wireKey, cached)) {
                        insertionOrder.remove(wireKey);
                    }
                }
            }
        }

        misses.increment();
        int stripe = stripeFor(wireKey);
        long startFlushEpoch = flushEpoch.get();
        long startStripeEpoch = stripeEpoch.get(stripe);

        V loaded = loader.apply(key);
        if (!eligible || (loaded == null && !config.cacheNulls())) {
            return loaded == null ? null : onReadCopy.apply(loaded);
        }

        V stored = onStoreCopy.apply(loaded);
        boolean hasExp = ttlNanos > 0L;
        long expiresAt = hasExp ? (System.nanoTime() + ttlNanos) : 0L;
        flushLock.readLock().lock();
        try {
            synchronized (stripeLocks[stripe]) {
                if (!closed && trackingActive
                        && flushEpoch.get() == startFlushEpoch
                        && stripeEpoch.get(stripe) == startStripeEpoch) {
                    synchronized (orderLock) {
                        if (!entries.containsKey(wireKey)) {
                            evictIfNeededLocked();
                            insertionOrder.add(wireKey);
                        }
                        entries.put(wireKey, new CacheEntry<>(stored, hasExp, expiresAt));
                    }
                }
            }
        } finally {
            flushLock.readLock().unlock();
        }
        return onReadCopy.apply(stored);
    }

    private void evictIfNeededLocked() {
        int max = config.maxEntries();
        while (entries.size() >= max && !insertionOrder.isEmpty()) {
            Iterator<String> it = insertionOrder.iterator();
            if (!it.hasNext()) {
                break;
            }
            String victim = it.next();
            it.remove();
            entries.remove(victim);
        }
    }

    /** Package-private diagnostic accessor verifying the eviction order set stays bounded <= maxEntries. */
    int orderSize() {
        synchronized (orderLock) {
            return insertionOrder.size();
        }
    }

    /** Manually invalidate a single key from the local cache. */
    public void invalidate(K key) {
        Preconditions.notNull(key, "key must not be null");
        invalidateWireKey(keyEncoder.apply(key));
    }

    private void invalidateWireKey(String wireKey) {
        int stripe = stripeFor(wireKey);
        flushLock.readLock().lock();
        try {
            synchronized (stripeLocks[stripe]) {
                stripeEpoch.incrementAndGet(stripe);
                entries.remove(wireKey);
                synchronized (orderLock) {
                    insertionOrder.remove(wireKey);
                }
            }
        } finally {
            flushLock.readLock().unlock();
        }
        invalidations.increment();
    }

    /** Clear all locally cached entries immediately. */
    public void invalidateAll() {
        flushLocal(false, false);
    }

    private void flushLocal(boolean markDisconnected, boolean countDisconnect) {
        flushLock.writeLock().lock();
        try {
            if (markDisconnected) {
                trackingActive = false;
            }
            flushEpoch.incrementAndGet();
            entries.clear();
            synchronized (orderLock) {
                insertionOrder.clear();
            }
        } finally {
            flushLock.writeLock().unlock();
        }
        flushes.increment();
        if (countDisconnect) {
            disconnectFlushes.increment();
        }
    }

    private void markTrackingRestored() {
        flushLock.writeLock().lock();
        try {
            flushEpoch.incrementAndGet();
            entries.clear();
            synchronized (orderLock) {
                insertionOrder.clear();
            }
            trackingActive = !closed;
        } finally {
            flushLock.writeLock().unlock();
        }
    }

    private void handlePushFrame(Object frame) {
        if (!(frame instanceof List<?> list) || list.size() < 2) {
            return;
        }
        Object kindObj = list.get(0);
        if (kindObj == null || !"invalidate".equalsIgnoreCase(kindObj.toString())) {
            return;
        }
        Object payload = list.get(1);
        if (payload == null) {
            // RESP3 FLUSHDB / FLUSHALL full-cache invalidation push
            flushLocal(false, false);
            return;
        }
        if (payload instanceof List<?> keys) {
            for (Object k : keys) {
                if (k != null) {
                    invalidateWireKey(k.toString());
                }
            }
        }
    }

    private void trackerLoop() {
        long delayMs = Math.max(10L, config.reconnectDelay().toMillis());
        long hbIntervalNs = config.heartbeatInterval().isZero() ? 0L : config.heartbeatInterval().toNanos();
        long hbTimeoutNs = config.heartbeatTimeout().toNanos();
        int pollMs = hbIntervalNs > 0L
                ? (int) Math.max(10L, Math.min(POLL_TIMEOUT_MS, Math.min(config.heartbeatInterval().toMillis(),
                        config.heartbeatTimeout().toMillis())))
                : POLL_TIMEOUT_MS;
        long lastActivityNs = System.nanoTime();
        boolean pingInFlight = false;
        long pingSentNs = 0L;
        try {
            while (!closed) {
                ValkeyRdmaConnection conn = this.trackingConn;
                if (conn == null) {
                    if (!reconnectTracking(delayMs)) {
                        continue;
                    }
                    conn = this.trackingConn;
                    if (conn == null) {
                        continue;
                    }
                    lastActivityNs = System.nanoTime();
                    pingInFlight = false;
                }
                try {
                    Object push = conn.pollPush(pollMs);
                    long nowNs = System.nanoTime();
                    if (push != null) {
                        lastActivityNs = nowNs;
                        if (push instanceof String s && "PONG".equalsIgnoreCase(s)) {
                            pingInFlight = false;
                        } else {
                            handlePushFrame(push);
                        }
                    } else if (hbIntervalNs > 0L) {
                        if (pingInFlight) {
                            if ((nowNs - pingSentNs) >= hbTimeoutNs) {
                                // Silent RDMA QP / TCP blackhole detected: flush cache & reconnect!
                                flushLocal(true, true);
                                closeTrackingConnQuietly();
                                pingInFlight = false;
                            }
                        } else if ((nowNs - lastActivityNs) >= hbIntervalNs) {
                            conn.sendPing();
                            pingInFlight = true;
                            pingSentNs = nowNs;
                        }
                    }
                } catch (RuntimeException err) {
                    if (closed) {
                        break;
                    }
                    // SAFETY INVARIANT: flush local cache immediately on any tracking connection drop!
                    flushLocal(true, true);
                    closeTrackingConnQuietly();
                    pingInFlight = false;
                }
            }
        } finally {
            // Even on unexpected Error, never leave trackingActive == true with a dead tracker thread.
            flushLocal(true, false);
            closeTrackingConnQuietly();
        }
    }

    private boolean reconnectTracking(long delayMs) {
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (closed) {
            return false;
        }
        try {
            ValkeyRdmaConnection fresh = openTrackingConnection();
            synchronized (connLock) {
                if (closed) {
                    try {
                        fresh.close();
                    } catch (RuntimeException ignored) {
                    }
                    return false;
                }
                this.trackingConn = fresh;
            }
            markTrackingRestored();
            return true;
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private void closeTrackingConnQuietly() {
        ValkeyRdmaConnection old;
        synchronized (connLock) {
            old = this.trackingConn;
            this.trackingConn = null;
        }
        if (old != null) {
            try {
                old.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

    /** True when the dedicated RESP3 tracking connection is healthy and local caching is active. */
    public boolean isTrackingActive() {
        return !closed && trackingActive;
    }

    /** Server-assigned {@code CLIENT ID} of the current tracking connection, or -1 if unavailable. */
    public long trackingClientId() {
        return trackingClientId;
    }

    /** Current number of locally cached entries. */
    public int size() {
        return entries.size();
    }

    /** Capture point-in-time cache metrics. */
    public Stats stats() {
        return new Stats(
                hits.sum(),
                misses.sum(),
                invalidations.sum(),
                flushes.sum(),
                disconnectFlushes.sum(),
                entries.size(),
                isTrackingActive());
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        flushLocal(true, false);
        closeTrackingConnQuietly();
        trackerThread.interrupt();
        try {
            trackerThread.join(5000L);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

}
