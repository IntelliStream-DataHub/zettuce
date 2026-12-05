package ai.intellistream.zettuce.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;

class ZettuceSpringIntegrationTest {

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

    @Configuration
    @EnableCaching
    static class TestCacheConfig {
        @Bean
        CachedProductService cachedProductService() {
            return new CachedProductService();
        }
    }

    static class CachedProductService {
        private final AtomicInteger calls = new AtomicInteger();

        public int callCount() {
            return calls.get();
        }

        @Cacheable(cacheNames = "products", key = "#id")
        public String findProduct(String id) {
            return "product-" + id + "-call-" + calls.incrementAndGet();
        }

        @CachePut(cacheNames = "products", key = "#id")
        public String updateProduct(String id, String value) {
            return value;
        }

        @CacheEvict(cacheNames = "products", key = "#id")
        public void evictProduct(String id) {
        }

        @CacheEvict(cacheNames = "products", allEntries = true)
        public void evictAll() {
        }
    }

    @Test
    void autoConfigSupportsRedisTemplateCacheableAndHealthIndicator() {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        ZettuceAutoConfiguration.class,
                        ZettuceHealthIndicatorAutoConfiguration.class))
                .withUserConfiguration(TestCacheConfig.class)
                .withPropertyValues(
                        "zettuce.host=127.0.0.1",
                        "zettuce.port=" + port,
                        "zettuce.transport=TCP",
                        "zettuce.pool-max-size=4");

        runner.run(ctx -> {
            assertNotNull(ctx.getBean(ZettuceConnectionFactory.class));
            StringRedisTemplate strTpl = ctx.getBean(StringRedisTemplate.class);
            @SuppressWarnings("unchecked")
            RedisTemplate<Object, Object> objTpl = (RedisTemplate<Object, Object>) ctx.getBean("redisTemplate");
            ZettuceHealthIndicator healthIndicator = ctx.getBean(ZettuceHealthIndicator.class);
            CachedProductService svc = ctx.getBean(CachedProductService.class);

            // 1. Actuator HealthIndicator
            Health health = healthIndicator.health();
            assertEquals(Status.UP, health.getStatus());
            assertEquals("PONG", health.getDetails().get("ping"));

            // 2. StringRedisTemplate: Strings, Expiry, Hashes, Lists, Sets, ZSets, Pipeline
            strTpl.opsForValue().set("spring:k1", "hello", Duration.ofSeconds(30));
            assertEquals("hello", strTpl.opsForValue().get("spring:k1"));
            assertTrue(strTpl.getExpire("spring:k1") > 0L);

            strTpl.opsForHash().putAll("spring:h", Map.of("f1", "a", "f2", "b"));
            assertEquals("a", strTpl.opsForHash().get("spring:h", "f1"));
            assertEquals(Map.of("f1", "a", "f2", "b"), strTpl.opsForHash().entries("spring:h"));

            strTpl.opsForList().leftPushAll("spring:l", "x", "y");
            assertEquals(List.of("y", "x"), strTpl.opsForList().range("spring:l", 0, -1));

            strTpl.opsForSet().add("spring:s", "m1", "m2");
            assertEquals(Set.of("m1", "m2"), strTpl.opsForSet().members("spring:s"));

            strTpl.opsForZSet().add("spring:z", "alpha", 1.5);
            strTpl.opsForZSet().add("spring:z", "beta", 2.5);
            assertEquals(1.5, strTpl.opsForZSet().score("spring:z", "alpha"));
            assertEquals(Set.of("alpha", "beta"), strTpl.opsForZSet().range("spring:z", 0, -1));

            // 3. RedisTemplate binary Java serialization
            objTpl.opsForValue().set("spring:obj", List.of("one", 2, true));
            assertEquals(List.of("one", 2, true), objTpl.opsForValue().get("spring:obj"));
            assertTrue(Boolean.TRUE.equals(objTpl.delete("spring:obj")));
            assertNull(objTpl.opsForValue().get("spring:obj"));

            // 4. @Cacheable, @CachePut, @CacheEvict via RedisCacheManager
            String first = svc.findProduct("42");
            String second = svc.findProduct("42");
            assertEquals("product-42-call-1", first);
            assertEquals(first, second);
            assertEquals(1, svc.callCount());

            svc.updateProduct("42", "updated-42");
            assertEquals("updated-42", svc.findProduct("42"));
            assertEquals(1, svc.callCount());

            svc.evictProduct("42");
            assertEquals("product-42-call-2", svc.findProduct("42"));
            assertEquals(2, svc.callCount());

            svc.evictAll();
            assertEquals("product-42-call-3", svc.findProduct("42"));
            assertEquals(3, svc.callCount());

            // 5. Pipelined execution & MULTI/EXEC transaction
            List<Object> pipeRes = strTpl.executePipelined((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                conn.stringCommands().set("spring:p1".getBytes(), "pv1".getBytes());
                conn.stringCommands().get("spring:p1".getBytes());
                return null;
            });
            assertEquals(List.of(Boolean.TRUE, "pv1"), pipeRes);

            List<Object> txRes = strTpl.execute((org.springframework.data.redis.core.RedisCallback<List<Object>>) conn -> {
                conn.multi();
                conn.stringCommands().set("spring:tx".getBytes(), "tv1".getBytes());
                conn.stringCommands().get("spring:tx".getBytes());
                return conn.exec();
            });
            assertNotNull(txRes);
            assertEquals(2, txRes.size());
            assertEquals(Boolean.TRUE, txRes.get(0));
            assertEquals("tv1", new String((byte[]) txRes.get(1)));

            // MUST-FIX #1 regression: MULTI inside pipeline and openPipeline inside MULTI are rejected explicitly
            org.junit.jupiter.api.Assertions.assertThrows(
                    org.springframework.dao.InvalidDataAccessApiUsageException.class,
                    () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.openPipeline();
                        try {
                            conn.multi();
                        } finally {
                            conn.closePipeline();
                        }
                        return null;
                    }));
            org.junit.jupiter.api.Assertions.assertThrows(
                    org.springframework.dao.InvalidDataAccessApiUsageException.class,
                    () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.multi();
                        try {
                            conn.openPipeline();
                        } finally {
                            conn.discard();
                        }
                        return null;
                    }));

            // MUST-FIX #2 regression: failed command (WRONGTYPE) inside EXEC throws DataAccessException (never returns error text as data)
            strTpl.opsForHash().put("spring:wrongtype", "f", "v");
            org.junit.jupiter.api.Assertions.assertThrows(
                    org.springframework.dao.DataAccessException.class,
                    () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.multi();
                        conn.stringCommands().set("spring:tx_ok".getBytes(), "ok".getBytes());
                        conn.stringCommands().get("spring:wrongtype".getBytes());
                        return conn.exec();
                    }));

            // SHOULD-FIX #1 regression: pipeline executes ALL queued commands even when an earlier command errors
            org.springframework.data.redis.connection.RedisPipelineException pipeEx =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            org.springframework.data.redis.connection.RedisPipelineException.class,
                            () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                                conn.openPipeline();
                                conn.stringCommands().get("spring:wrongtype".getBytes());
                                conn.stringCommands().set("spring:after_pipe_err".getBytes(), "completed".getBytes());
                                return conn.closePipeline();
                            }));
            assertEquals(2, pipeEx.getPipelineResult().size());
            assertEquals("completed", strTpl.opsForValue().get("spring:after_pipe_err"));

            // SHOULD-FIX #2 regression: SCAN inside MULTI rejected
            org.junit.jupiter.api.Assertions.assertThrows(
                    org.springframework.dao.InvalidDataAccessApiUsageException.class,
                    () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.multi();
                        try {
                            conn.keyCommands().scan(org.springframework.data.redis.core.ScanOptions.NONE);
                        } finally {
                            conn.discard();
                        }
                        return null;
                    }));

            // SHOULD-FIX #3 regression: pipelined pTtl(key, SECONDS) converts ms -> seconds inside deferred converter
            strTpl.opsForValue().set("spring:pttl_pipe", "v", Duration.ofSeconds(30));
            List<Object> ttlPipe = strTpl.execute((org.springframework.data.redis.core.RedisCallback<List<Object>>) conn -> {
                conn.openPipeline();
                conn.keyCommands().pTtl("spring:pttl_pipe".getBytes(), TimeUnit.SECONDS);
                conn.serverCommands().info();
                return conn.closePipeline();
            });
            assertNotNull(ttlPipe);
            long ttlSec = ((Number) ttlPipe.get(0)).longValue();
            assertTrue(ttlSec > 0L && ttlSec <= 30L, "Expected seconds in (0, 30], got " + ttlSec);
            assertTrue(ttlPipe.get(1) instanceof java.util.Properties);

            // SHOULD-FIX #5 & #6 regression: Unix-timestamp Expiration (PXAT) + EVAL scripting
            long futureMs = System.currentTimeMillis() + 25_000L;
            strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                conn.stringCommands().set(
                        "spring:pxat".getBytes(), "v".getBytes(),
                        org.springframework.data.redis.core.types.Expiration.unixTimestamp(futureMs, TimeUnit.MILLISECONDS),
                        org.springframework.data.redis.connection.RedisStringCommands.SetOption.UPSERT);
                return null;
            });
            long pxatTtl = strTpl.getExpire("spring:pxat");
            assertTrue(pxatTtl > 0L && pxatTtl <= 30L, "Expected PXAT TTL in (0, 30]s, got " + pxatTtl);
            byte[] evalOut = strTpl.execute((org.springframework.data.redis.core.RedisCallback<byte[]>) conn ->
                    conn.scriptingCommands().eval(
                            "return KEYS[1]".getBytes(),
                            org.springframework.data.redis.connection.ReturnType.VALUE,
                            1,
                            "ek1".getBytes()));
            assertEquals("ek1", new String(evalOut));

            // SHOULD-FIX #1 (Round 2): Lua `return false` (nil reply) with ReturnType.BOOLEAN returns Boolean.FALSE
            Boolean luaFalse = strTpl.execute((org.springframework.data.redis.core.RedisCallback<Boolean>) conn ->
                    conn.scriptingCommands().eval(
                            "return false".getBytes(),
                            org.springframework.data.redis.connection.ReturnType.BOOLEAN,
                            0));
            assertEquals(Boolean.FALSE, luaFalse);

            // SHOULD-FIX #9: hIncrBy, zIncrBy, expireAt, pExpireAt, KEEPTTL
            assertEquals(5L, strTpl.opsForHash().increment("spring:hinc", "c", 5L));
            assertEquals(8L, strTpl.opsForHash().increment("spring:hinc", "c", 3L));
            assertEquals(2.5, strTpl.opsForZSet().incrementScore("spring:zinc", "m", 2.5));
            assertEquals(4.0, strTpl.opsForZSet().incrementScore("spring:zinc", "m", 1.5));
            strTpl.opsForValue().set("spring:keep", "v1", Duration.ofSeconds(25));
            strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                conn.stringCommands().set(
                        "spring:keep".getBytes(), "v2".getBytes(),
                        org.springframework.data.redis.core.types.Expiration.keepTtl(),
                        org.springframework.data.redis.connection.RedisStringCommands.SetOption.UPSERT);
                return null;
            });
            assertEquals("v2", strTpl.opsForValue().get("spring:keep"));
            assertTrue(strTpl.getExpire("spring:keep") > 0L);
            strTpl.opsForValue().set("spring:exat", "v");
            assertTrue(Boolean.TRUE.equals(strTpl.expireAt("spring:exat", java.time.Instant.now().plusSeconds(20))));
            assertTrue(strTpl.getExpire("spring:exat") > 0L);

            // MUST-FIX #2 (Round 3): SCAN with KeyScanOptions TYPE filter only returns keys of that type
            strTpl.opsForValue().set("scantype:str1", "hello");
            strTpl.opsForHash().put("scantype:hash1", "f", "v");
            strTpl.opsForList().leftPush("scantype:list1", "a");
            var stringOnly = new java.util.ArrayList<String>();
            try (var cur = strTpl.scan(org.springframework.data.redis.core.KeyScanOptions.scanOptions()
                    .match("scantype:*")
                    .type(org.springframework.data.redis.connection.DataType.STRING)
                    .build())) {
                cur.forEachRemaining(stringOnly::add);
            }
            assertEquals(List.of("scantype:str1"), stringOnly);
        });
    }

    @Test
    void autoConfigBacksOffWhenUserSuppliesCustomConnectionFactoryAndCacheManager() {
        // MUST-FIX #3 & #4 regression: custom RedisConnectionFactory + Actuator + custom CacheManager must start cleanly
        org.springframework.data.redis.connection.RedisConnectionFactory customFactory =
                (org.springframework.data.redis.connection.RedisConnectionFactory) java.lang.reflect.Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] { org.springframework.data.redis.connection.RedisConnectionFactory.class },
                        (p, m, a) -> null);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        ZettuceAutoConfiguration.class,
                        ZettuceHealthIndicatorAutoConfiguration.class))
                .withBean(org.springframework.data.redis.connection.RedisConnectionFactory.class, () -> customFactory)
                .withBean(org.springframework.cache.CacheManager.class,
                        () -> new org.springframework.cache.concurrent.ConcurrentMapCacheManager("custom"))
                .run(ctx -> {
                    assertTrue(ctx.getStartupFailure() == null, "Unexpected startup failure: " + ctx.getStartupFailure());
                    assertTrue(ctx.getBeansOfType(ZettuceHealthIndicator.class).isEmpty());
                    assertEquals(1, ctx.getBeansOfType(org.springframework.cache.CacheManager.class).size());
                });

        // SHOULD-FIX #4 (Round 3): spring.cache.type=none suppresses zettuceCacheManager
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ZettuceAutoConfiguration.class))
                .withPropertyValues(
                        "zettuce.host=127.0.0.1",
                        "zettuce.port=" + port,
                        "zettuce.transport=TCP",
                        "spring.cache.type=none")
                .run(ctx -> {
                    assertTrue(ctx.getStartupFailure() == null);
                    assertTrue(ctx.getBeansOfType(org.springframework.cache.CacheManager.class).isEmpty());
                });
    }

    @Test
    void resp3ZRangeWithScoresMultipleListenersTlsBindingAndHealthDown() throws Exception {
        // SHOULD-FIX #4 & #3 (Round 2): RESP3 zRangeWithScores (native RESP3 double) + multiple CommandListener beans
        AtomicInteger l1 = new AtomicInteger();
        AtomicInteger l2 = new AtomicInteger();
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        ZettuceAutoConfiguration.class,
                        ZettuceHealthIndicatorAutoConfiguration.class))
                .withBean("listener1", ai.intellistream.zettuce.CommandListener.class, () -> new ai.intellistream.zettuce.CommandListener() {
                    @Override public void onCommandSuccess(CommandContext c, Object t, long ns) { l1.incrementAndGet(); }
                })
                .withBean("listener2", ai.intellistream.zettuce.CommandListener.class, () -> new ai.intellistream.zettuce.CommandListener() {
                    @Override public void onCommandSuccess(CommandContext c, Object t, long ns) { l2.incrementAndGet(); }
                })
                .withPropertyValues(
                        "zettuce.host=127.0.0.1",
                        "zettuce.port=" + port,
                        "zettuce.transport=TCP",
                        "zettuce.resp-version=3",
                        "zettuce.cache-ttl=15s")
                .run(ctx -> {
                    assertTrue(ctx.getStartupFailure() == null, "Unexpected startup failure: " + ctx.getStartupFailure());
                    StringRedisTemplate tpl = ctx.getBean(StringRedisTemplate.class);
                    tpl.opsForZSet().add("spring:r3z", "one", 1.25);
                    tpl.opsForZSet().add("spring:r3z", "two", 2.75);
                    var tuples = tpl.opsForZSet().rangeWithScores("spring:r3z", 0, -1);
                    assertNotNull(tuples);
                    assertEquals(2, tuples.size());
                    var it = tuples.iterator();
                    var t1 = it.next();
                    var t2 = it.next();
                    assertEquals("one", t1.getValue());
                    assertEquals(1.25, t1.getScore());
                    assertEquals("two", t2.getValue());
                    assertEquals(2.75, t2.getScore());
                    assertTrue(l1.get() >= 3 && l2.get() >= 3);
                });

        // SHOULD-FIX #9: real Spring Boot property binding for zettuce.tls.* AND health indicator DOWN on unreachable port
        int closedPort;
        try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        ZettuceAutoConfiguration.class,
                        ZettuceHealthIndicatorAutoConfiguration.class))
                .withPropertyValues(
                        "zettuce.host=127.0.0.1",
                        "zettuce.port=" + closedPort,
                        "zettuce.transport=TCP",
                        "zettuce.connect-timeout=200ms",
                        "zettuce.tls.enabled=true",
                        "zettuce.tls.sni-host=valkey.example.com",
                        "zettuce.tls.verify-mode=CA_ONLY",
                        "zettuce.tls.min-version=TLS_1_3")
                .run(ctx -> {
                    ZettuceProperties props = ctx.getBean(ZettuceProperties.class);
                    var opts = props.toConnectionOptions();
                    assertNotNull(opts.getTlsOptions());
                    assertTrue(opts.getTlsOptions().isEnabled());
                    assertEquals("valkey.example.com", opts.getTlsOptions().getSniHost());
                    assertEquals(ai.intellistream.zettuce.TlsOptions.VerifyMode.CA_ONLY, opts.getTlsOptions().getVerifyMode());
                    assertEquals(ai.intellistream.zettuce.TlsOptions.TlsVersion.TLS_1_3, opts.getTlsOptions().getMinVersion());
                    Health downHealth = ctx.getBean(ZettuceHealthIndicator.class).health();
                    assertEquals(Status.DOWN, downHealth.getStatus());
                });
    }

    @Test
    void serverOperationalErrorsNoscriptFallbackAndMidPipelineDrop() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ZettuceAutoConfiguration.class))
                .withPropertyValues(
                        "zettuce.host=127.0.0.1",
                        "zettuce.port=" + port,
                        "zettuce.transport=TCP",
                        "zettuce.pool-max-size=2")
                .run(ctx -> {
                    StringRedisTemplate strTpl = ctx.getBean(StringRedisTemplate.class);
                    strTpl.opsForValue().set("spring:err:steady", "ok");

                    // 1. DefaultRedisScript NOSCRIPT -> automatic EVAL fallback via DefaultScriptExecutor
                    var script = new org.springframework.data.redis.core.script.DefaultRedisScript<>(
                            "return KEYS[1] -- spring-noscript-fallback", String.class);
                    assertEquals("spring:noscript:key", strTpl.execute(script, List.of("spring:noscript:key")));

                    // 2. Operational server errors (OOM, MISCONF, BUSY, MASTERDOWN, CROSSSLOT) surface as
                    //    RedisSystemException while keeping pooled connections healthy
                    String[][] errCases = {
                        {"OOM command not allowed when used memory > 'maxmemory'.", "SET", "OOM"},
                        {"MISCONF Redis is configured to save RDB snapshots, but it is currently not able to persist on disk.", "SET", "MISCONF"},
                        {"BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", "GET", "BUSY"},
                        {"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", "GET", "MASTERDOWN"},
                        {"CROSSSLOT Keys in request don't hash to the same slot", "MGET", "CROSSSLOT"},
                    };
                    for (String[] tc : errCases) {
                        strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                            conn.execute("FAKE", "REDIRECT".getBytes(), tc[0].getBytes(), tc[1].getBytes(), "1".getBytes());
                            return null;
                        });
                        var ex = org.junit.jupiter.api.Assertions.assertThrows(
                                org.springframework.data.redis.RedisSystemException.class,
                                () -> {
                                    if ("SET".equals(tc[1])) {
                                        strTpl.opsForValue().set("spring:err:tmp", "v");
                                    } else if ("MGET".equals(tc[1])) {
                                        strTpl.opsForValue().multiGet(List.of("a", "b"));
                                    } else {
                                        strTpl.opsForValue().get("spring:err:steady");
                                    }
                                });
                        assertTrue(ex.getMessage() != null && ex.getMessage().contains(tc[2]),
                                "Expected " + tc[2] + " in: " + ex.getMessage());
                        assertEquals("ok", strTpl.opsForValue().get("spring:err:steady"));
                    }

                    // 3. Abrupt mid-flight connection drop on idempotent GET recovers transparently
                    strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.execute("FAKE", "DROP_NEXT".getBytes(), "GET".getBytes(), "1".getBytes());
                        return null;
                    });
                    assertEquals("ok", strTpl.opsForValue().get("spring:err:steady"));

                    // 4. Mid-pipeline transport drop aborts remaining commands cleanly with RedisPipelineException
                    //    and the pool recovers on subsequent operations
                    strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                        conn.execute("FAKE", "DROP_NEXT".getBytes(), "SET".getBytes(), "1".getBytes());
                        return null;
                    });
                    var pipeDropEx = org.junit.jupiter.api.Assertions.assertThrows(
                            org.springframework.data.redis.connection.RedisPipelineException.class,
                            () -> strTpl.execute((org.springframework.data.redis.core.RedisCallback<Object>) conn -> {
                                conn.openPipeline();
                                conn.stringCommands().get("spring:err:steady".getBytes());
                                conn.stringCommands().set("spring:err:pdrop".getBytes(), "v".getBytes());
                                conn.stringCommands().get("spring:err:steady".getBytes());
                                return conn.closePipeline();
                            }));
                    assertTrue(pipeDropEx.getPipelineResult().size() >= 2,
                            "Expected partial results + error in pipeline result");
                    assertEquals("ok", strTpl.opsForValue().get("spring:err:steady"));
                });
    }

}
