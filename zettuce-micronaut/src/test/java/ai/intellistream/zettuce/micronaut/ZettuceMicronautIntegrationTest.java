package ai.intellistream.zettuce.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.zettuce.ZettuceCodec;
import io.micronaut.cache.annotation.CacheInvalidate;
import io.micronaut.cache.annotation.CachePut;
import io.micronaut.cache.annotation.Cacheable;
import io.micronaut.context.ApplicationContext;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.HealthResult;
import jakarta.inject.Singleton;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class ZettuceMicronautIntegrationTest {

    private static Process serverProc;
    private static int port;

    @BeforeAll
    static void startServer() throws Exception {
        Path script = Path.of("..", "tests", "fake_resp_server.py").toAbsolutePath().normalize();
        if (!Files.exists(script)) {
            script = Path.of("tests", "fake_resp_server.py").toAbsolutePath().normalize();
        }
        ProcessBuilder pb = new ProcessBuilder("python3", script.toString(), "--host", "127.0.0.1", "--port", "0");
        pb.redirectErrorStream(true);
        serverProc = pb.start();
        BufferedReader reader = new BufferedReader(new InputStreamReader(serverProc.getInputStream()));
        String line = reader.readLine();
        assertNotNull(line, "fake_resp_server.py failed to start");
        assertTrue(line.startsWith("FAKE_RESP_SERVER_READY "), "Unexpected startup line: " + line);
        String[] parts = line.trim().split("\\s+");
        port = Integer.parseInt(parts[parts.length - 1]);
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (serverProc != null) {
            serverProc.destroy();
            if (!serverProc.waitFor(3, TimeUnit.SECONDS)) {
                serverProc.destroyForcibly();
            }
        }
    }

    @Singleton
    static class CachedCatalogService {
        private final AtomicInteger calls = new AtomicInteger();

        int callCount() {
            return calls.get();
        }

        @Cacheable("catalog")
        public String lookupItem(String id) {
            return "item-" + id + "-v" + calls.incrementAndGet();
        }

        @CachePut(value = "catalog", parameters = "id")
        public String replaceItem(String id, String newValue) {
            return newValue;
        }

        @CacheInvalidate("catalog")
        public void evictItem(String id) {
        }

        @CacheInvalidate(value = "catalog", all = true)
        public void evictAll() {
        }
    }

    @Test
    void micronautContextSupportsCacheableTemplateAsyncCacheAndHealth() throws Exception {
        Map<String, Object> props = Map.of(
                "zettuce.host", "127.0.0.1",
                "zettuce.port", port,
                "zettuce.transport", "TCP",
                "zettuce.pool-max-size", 4,
                "zettuce.cache-ttl", "30s");

        try (ApplicationContext ctx = ApplicationContext.run(props)) {
            @SuppressWarnings("unchecked")
            ZettuceTemplate<String, String> tpl = ctx.getBean(ZettuceTemplate.class);
            ZettuceCacheManager cacheManager = ctx.getBean(ZettuceCacheManager.class);
            ZettuceHealthIndicator healthIndicator = ctx.getBean(ZettuceHealthIndicator.class);
            CachedCatalogService catalog = ctx.getBean(CachedCatalogService.class);

            // 1. Micronaut HealthIndicator
            HealthResult hr = Mono.from(healthIndicator.getResult()).block(Duration.ofSeconds(3));
            assertNotNull(hr);
            assertEquals(HealthStatus.UP, hr.getStatus());
            assertEquals("zettuce", hr.getName());

            // 2. ZettuceTemplate (String + custom binary Integer codec)
            tpl.set("mn:k1", "v1", Duration.ofSeconds(20));
            assertEquals("v1", tpl.get("mn:k1"));
            assertTrue(tpl.ttl("mn:k1") > 0L);
            tpl.hset("mn:h", "f1", "hv1");
            assertEquals("hv1", tpl.hget("mn:h", "f1"));
            tpl.lpush("mn:l", "a", "b");
            assertEquals(List.of("b", "a"), tpl.lrange("mn:l", 0, -1));
            tpl.zadd("mn:z", 2.5, "m1");
            assertEquals(2.5, tpl.zscore("mn:z", "m1"));

            ZettuceCodec<String, Integer> intCodec = new ZettuceCodec<>() {
                @Override public byte[] encodeKey(String k) { return k.getBytes(StandardCharsets.UTF_8); }
                @Override public String decodeKey(byte[] b) { return new String(b, StandardCharsets.UTF_8); }
                @Override public byte[] encodeValue(Integer v) { return ByteBuffer.allocate(4).putInt(v).array(); }
                @Override public Integer decodeValue(byte[] b) { return ByteBuffer.wrap(b).getInt(); }
            };
            ZettuceTemplate<String, Integer> intTpl = tpl.withCodec(intCodec);
            intTpl.set("mn:int", 987654);
            assertEquals(987654, intTpl.get("mn:int"));
            assertEquals(1L, intTpl.del("mn:int"));
            assertNull(intTpl.get("mn:int"));

            // 3. Micronaut @Cacheable, @CachePut, @CacheInvalidate
            assertEquals("item-A-v1", catalog.lookupItem("A"));
            assertEquals("item-A-v1", catalog.lookupItem("A"));
            assertEquals(1, catalog.callCount());

            catalog.replaceItem("A", "item-A-custom");
            assertEquals("item-A-custom", catalog.lookupItem("A"));
            assertEquals(1, catalog.callCount());

            catalog.evictItem("A");
            assertEquals("item-A-v2", catalog.lookupItem("A"));
            assertEquals(2, catalog.callCount());

            catalog.evictAll();
            assertEquals("item-A-v3", catalog.lookupItem("A"));
            assertEquals(3, catalog.callCount());

            // 4. AsyncCache view
            var asyncCache = cacheManager.getCache("async-test").async();
            assertTrue(asyncCache.put("ak1", "aval1").get(3, TimeUnit.SECONDS));
            assertEquals(Optional.of("aval1"), asyncCache.get("ak1", String.class).get(3, TimeUnit.SECONDS));
            assertTrue(asyncCache.invalidate("ak1").get(3, TimeUnit.SECONDS));
            assertEquals(Optional.empty(), asyncCache.get("ak1", String.class).get(3, TimeUnit.SECONDS));

            // SHOULD-FIX #7 & MUST-FIX #1 (Round 2) regression:
            // (a) distinct multi-arg ParametersKeys must not collide
            // (b) shared-instance vs distinct-instance equal ParametersKeys MUST map to the exact same Valkey key!
            var keyCache = cacheManager.getCache("keys-test");
            var pk1 = new io.micronaut.cache.interceptor.ParametersKey("a, b", "c");
            var pk2 = new io.micronaut.cache.interceptor.ParametersKey("a", "b, c");
            keyCache.put(pk1, "first");
            keyCache.put(pk2, "second");
            assertEquals(Optional.of("first"), keyCache.get(pk1, String.class));
            assertEquals(Optional.of("second"), keyCache.get(pk2, String.class));

            String shared = "USD";
            var pkShared = new io.micronaut.cache.interceptor.ParametersKey(shared, shared);
            var pkDistinct = new io.micronaut.cache.interceptor.ParametersKey(new String("USD"), new String("USD"));
            keyCache.put(pkShared, "1.00");
            assertEquals(Optional.of("1.00"), keyCache.get(pkDistinct, String.class));
            keyCache.invalidate(pkDistinct);
            assertEquals(Optional.empty(), keyCache.get(pkShared, String.class));

            byte[] rawKey1 = new byte[] { (byte) 0xFE };
            byte[] rawKey2 = new byte[] { (byte) 0xFF };
            keyCache.put(rawKey1, "v-fe");
            keyCache.put(rawKey2, "v-ff");
            assertEquals(Optional.of("v-fe"), keyCache.get(rawKey1, String.class));
            assertEquals(Optional.of("v-ff"), keyCache.get(rawKey2, String.class));

            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> keyCache.put(new Object(), "bad"));
            // Key overriding hashCode/equals without overriding toString() is also rejected
            Object hashOnlyKey = new Object() {
                @Override public int hashCode() { return 42; }
                @Override public boolean equals(Object o) { return o == this; }
            };
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> keyCache.put(hashOnlyKey, "bad"));
            // Key returning null from toString() throws IllegalArgumentException (not NPE)
            Object nullToStringKey = new Object() {
                @Override public String toString() { return null; }
            };
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> keyCache.put(nullToStringKey, "bad"));

            // Verify Serializable value round-trip (e.g. UUID) works under the conservative default filter
            java.util.UUID id = java.util.UUID.randomUUID();
            keyCache.put("uuid-key", id);
            assertEquals(Optional.of(id), keyCache.get("uuid-key", java.util.UUID.class));

            // MUST-FIX #1 (Round 3): Set/Map keys are order-independent, List vs Set don't collide, Path doesn't StackOverflow, Date uses millis
            var set1 = new java.util.LinkedHashSet<>(List.of("x", "y", "z"));
            var set2 = new java.util.LinkedHashSet<>(List.of("z", "x", "y"));
            keyCache.put(set1, "same-set");
            assertEquals(Optional.of("same-set"), keyCache.get(set2, String.class));
            assertEquals(Optional.empty(), keyCache.get(List.of("x", "y", "z"), String.class));

            var map1 = new java.util.LinkedHashMap<String, Integer>();
            map1.put("a", 1);
            map1.put("b", 2);
            var map2 = new java.util.LinkedHashMap<String, Integer>();
            map2.put("b", 2);
            map2.put("a", 1);
            keyCache.put(map1, "same-map");
            assertEquals(Optional.of("same-map"), keyCache.get(map2, String.class));

            Path pKey = Path.of("rel-file");
            keyCache.put(pKey, "path-val");
            assertEquals(Optional.of("path-val"), keyCache.get(Path.of("rel-file"), String.class));

            var d1 = new java.util.Date(1_700_000_000_100L);
            var d2 = new java.util.Date(1_700_000_000_900L);
            keyCache.put(d1, "ms-100");
            keyCache.put(d2, "ms-900");
            assertEquals(Optional.of("ms-100"), keyCache.get(d1, String.class));
            assertEquals(Optional.of("ms-900"), keyCache.get(d2, String.class));

            // SHOULD-FIX #7 (Round 2): put(k, null) invalidates so subsequent putIfAbsent succeeds
            keyCache.put("null-test", "initial");
            keyCache.put("null-test", null);
            assertEquals(Optional.empty(), keyCache.putIfAbsent("null-test", "after-null"));
            assertEquals(Optional.of("after-null"), keyCache.get("null-test", String.class));

            // SHOULD-FIX #6 & #8 regression: cache name prefix isolation ("a" vs "a:b") & glob escaping ("cat*a" vs "catXa")
            var cacheA = cacheManager.getCache("a");
            var cacheAB = cacheManager.getCache("a:b");
            cacheA.put("k", "only-a");
            cacheAB.put("k", "only-ab");
            cacheA.invalidateAll();
            assertEquals(Optional.empty(), cacheA.get("k", String.class));
            assertEquals(Optional.of("only-ab"), cacheAB.get("k", String.class));

            var globCache = cacheManager.getCache("cat*a");
            var siblingCache = cacheManager.getCache("catXa");
            globCache.put("k", "from-glob");
            siblingCache.put("k", "from-sibling");
            globCache.invalidateAll();
            assertEquals(Optional.empty(), globCache.get("k", String.class));
            assertEquals(Optional.of("from-sibling"), siblingCache.get("k", String.class));
        }
    }

    @Test
    void disablingZettuceDeserializationFilterPerCacheTtlTlsBindingAndHealthDown() throws Exception {
        // MUST-FIX #5 regression: zettuce.enabled=false must NOT break ApplicationContext startup with @Cacheable beans
        try (ApplicationContext ctx = ApplicationContext.run(Map.of("zettuce.enabled", "false"))) {
            assertTrue(ctx.findBean(ZettuceCacheManager.class).isEmpty());
            assertTrue(ctx.findBean(ZettuceHealthIndicator.class).isEmpty());
            CachedCatalogService catalog = ctx.getBean(CachedCatalogService.class);
            assertNotNull(catalog);
        }

        // SHOULD-FIX #8 & #9 regression: default conservative filter blocks non-allowlisted classes (e.g. ArrayList)
        // AND per-cache expire-after-write TTL is honored AND multiple CommandListener beans compose cleanly
        Map<String, Object> props = Map.of(
                "zettuce.host", "127.0.0.1",
                "zettuce.port", port,
                "zettuce.transport", "TCP",
                "micronaut.caches.short-ttl.expire-after-write", "150ms");
        AtomicInteger l1 = new AtomicInteger();
        AtomicInteger l2 = new AtomicInteger();
        try (ApplicationContext ctx = ApplicationContext.builder(props).build()) {
            ctx.registerSingleton(ai.intellistream.zettuce.CommandListener.class, new ai.intellistream.zettuce.CommandListener() {
                @Override public void onCommandSuccess(CommandContext c, Object t, long ns) { l1.incrementAndGet(); }
            });
            ctx.registerSingleton(ai.intellistream.zettuce.CommandListener.class, new ai.intellistream.zettuce.CommandListener() {
                @Override public void onCommandSuccess(CommandContext c, Object t, long ns) { l2.incrementAndGet(); }
            });
            ctx.start();
            ZettuceCacheManager cm = ctx.getBean(ZettuceCacheManager.class);
            var defaultFiltered = cm.getCache("filtered-ser");
            // SHOULD-FIX #3 (Round 3): fail fast on put() when class is rejected by deserialization filter
            org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> defaultFiltered.put("k", new java.util.ArrayList<>(List.of("blocked"))));

            var shortCache = cm.getCache("short-ttl");
            shortCache.put("ephemeral", "v");
            assertEquals(Optional.of("v"), shortCache.get("ephemeral", String.class));
            Thread.sleep(220);
            assertEquals(Optional.empty(), shortCache.get("ephemeral", String.class));
            assertTrue(l1.get() >= 3 && l2.get() >= 3);
        }

        // SHOULD-FIX #9: real Micronaut property binding for zettuce.tls.* AND HealthStatus.DOWN on unreachable port
        int closedPort;
        try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        Map<String, Object> tlsProps = Map.of(
                "zettuce.host", "127.0.0.1",
                "zettuce.port", closedPort,
                "zettuce.transport", "TCP",
                "zettuce.connect-timeout", "200ms",
                "zettuce.tls.enabled", true,
                "zettuce.tls.sni-host", "mn.example.com",
                "zettuce.tls.verify-mode", "CA_ONLY",
                "zettuce.tls.min-version", "TLS_1_3");
        try (ApplicationContext ctx = ApplicationContext.run(tlsProps)) {
            ZettuceConfiguration bound = ctx.getBean(ZettuceConfiguration.class);
            var opts = bound.toConnectionOptions();
            assertNotNull(opts.getTlsOptions());
            assertTrue(opts.getTlsOptions().isEnabled());
            assertEquals("mn.example.com", opts.getTlsOptions().getSniHost());
            assertEquals(ai.intellistream.zettuce.TlsOptions.VerifyMode.CA_ONLY, opts.getTlsOptions().getVerifyMode());
            assertEquals(ai.intellistream.zettuce.TlsOptions.TlsVersion.TLS_1_3, opts.getTlsOptions().getMinVersion());

            HealthResult hr = Mono.from(ctx.getBean(ZettuceHealthIndicator.class).getResult()).block(Duration.ofSeconds(3));
            assertNotNull(hr);
            assertEquals(HealthStatus.DOWN, hr.getStatus());
        }
    }

    @Test
    void serverOperationalErrorsAndReconnectRecovery() {
        Map<String, Object> props = Map.of(
                "zettuce.host", "127.0.0.1",
                "zettuce.port", port,
                "zettuce.transport", "TCP",
                "zettuce.pool-max-size", 2);

        try (ApplicationContext ctx = ApplicationContext.run(props)) {
            @SuppressWarnings("unchecked")
            ZettuceTemplate<String, String> tpl = ctx.getBean(ZettuceTemplate.class);
            CachedCatalogService catalog = ctx.getBean(CachedCatalogService.class);
            ai.intellistream.zettuce.ValkeyRdmaPool pool = ctx.getBean(ai.intellistream.zettuce.ValkeyRdmaPool.class);

            tpl.set("mn:err:steady", "ok");

            // 1. Operational server errors (OOM, MISCONF, BUSY, MASTERDOWN) surface cleanly
            //    as ValkeyCommandException without poisoning the shared ValkeyRdmaPool
            String[][] errCases = {
                {"OOM command not allowed when used memory > 'maxmemory'.", "SET", "OOM"},
                {"MISCONF Redis is configured to save RDB snapshots, but it is currently not able to persist on disk.", "SET", "MISCONF"},
                {"BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", "GET", "BUSY"},
                {"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", "GET", "MASTERDOWN"},
            };
            for (String[] tc : errCases) {
                try (var conn = pool.borrow()) {
                    conn.execute("FAKE", "REDIRECT", tc[0], tc[1], "1");
                }
                var ex = org.junit.jupiter.api.Assertions.assertThrows(
                        ai.intellistream.zettuce.ValkeyCommandException.class,
                        () -> {
                            if ("SET".equals(tc[1])) {
                                tpl.set("mn:err:tmp", "v");
                            } else {
                                tpl.get("mn:err:steady");
                            }
                        });
                assertTrue(ex.getMessage() != null && ex.getMessage().contains(tc[2]),
                        "Expected " + tc[2] + " in: " + ex.getMessage());
                assertEquals("ok", tpl.get("mn:err:steady"));
            }

            // 2. Abrupt server drop on idempotent GET recovers transparently on both ZettuceTemplate and @Cacheable
            assertEquals("item-drop-v1", catalog.lookupItem("drop"));
            assertEquals(1, catalog.callCount());

            try (var conn = pool.borrow()) {
                conn.execute("FAKE", "DROP_NEXT", "GET", "1");
            }
            assertEquals("ok", tpl.get("mn:err:steady"));

            try (var conn = pool.borrow()) {
                conn.execute("FAKE", "DROP_NEXT", "GET", "1");
            }
            assertEquals("item-drop-v1", catalog.lookupItem("drop"));
            assertEquals(1, catalog.callCount());
        }
    }

}
