package ai.intellistream.zettuce.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.intellistream.zettuce.CommandListener;
import ai.intellistream.zettuce.RdmaConnectionOptions;
import ai.intellistream.zettuce.ValkeyCommandException;
import ai.intellistream.zettuce.ValkeyRdmaClient;
import ai.intellistream.zettuce.ValkeyRdmaConnection;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import ai.intellistream.zettuce.ZettuceClientCache;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class ZettuceObservabilityTest {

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

    @Test
    void recordsMicrometerMetersAndOpenTelemetrySpans() throws Exception {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ZettuceMicrometerBinder micrometer = new ZettuceMicrometerBinder();
        micrometer.bindTo(meterRegistry);

        InMemorySpanExporter spanExporter = InMemorySpanExporter.create();
        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
                .build();
        OpenTelemetrySdk otel = OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .build();
        ZettuceOpenTelemetryListener otelListener = new ZettuceOpenTelemetryListener(otel);
        CommandListener.LatencyRecorder latencyRecorder = new CommandListener.LatencyRecorder();

        RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                .transport(RdmaConnectionOptions.Transport.TCP)
                .ioTimeout(Duration.ofSeconds(3))
                .commandListener(new CompositeCommandListener(micrometer, otelListener, latencyRecorder))
                .build();

        try (ValkeyRdmaPool pool = ValkeyRdmaClient.create("127.0.0.1", port, opts).createPool(4)) {
            micrometer.bindPool("main", pool);

            try (ValkeyRdmaConnection c = pool.borrow()) {
                assertEquals("OK", c.set("obs:k1", "v1"));
                assertEquals("v1", c.get("obs:k1"));
                var b = c.batch();
                b.set("obs:b1", "bv1");
                b.get("obs:b1");
                List<Object> batchRes = b.execute();
                assertEquals(List.of("OK", "bv1"), batchRes);
                assertThrows(ValkeyCommandException.class, () -> c.execute("NO_SUCH_OBS_CMD"));
            }

            try (ZettuceClientCache<String, String> cache = ZettuceClientCache.forStrings(
                    pool, "127.0.0.1", port,
                    RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP).build(),
                    ZettuceClientCache.Config.builder().prefixes("obs:").build())) {
                micrometer.bindClientCache("users", cache);
                assertEquals("v1", cache.get("obs:k1")); // miss
                assertEquals("v1", cache.get("obs:k1")); // hit
                try (ValkeyRdmaConnection writer = pool.borrow()) {
                    writer.set("obs:k1", "v2");
                }
                long deadline = System.currentTimeMillis() + 2000;
                while (System.currentTimeMillis() < deadline && cache.stats().invalidations() == 0L) {
                    Thread.sleep(10);
                }

                Gauge cacheSize = meterRegistry.find("zettuce.cache.size").tag("cache", "users").gauge();
                FunctionCounter hits = meterRegistry.find("zettuce.cache.hits").tag("cache", "users").functionCounter();
                FunctionCounter misses = meterRegistry.find("zettuce.cache.misses").tag("cache", "users").functionCounter();
                FunctionCounter invalidations = meterRegistry.find("zettuce.cache.invalidations").tag("cache", "users").functionCounter();
                assertNotNull(cacheSize);
                assertNotNull(hits);
                assertNotNull(misses);
                assertNotNull(invalidations);
                assertEquals(1.0, hits.count());
                assertEquals(1.0, misses.count());
                assertTrue(invalidations.count() >= 1.0);
            }

            Timer setTimer = meterRegistry.find("zettuce.command.duration")
                    .tag("command", "SET")
                    .tag("outcome", "success")
                    .timer();
            assertNotNull(setTimer);
            assertTrue(setTimer.count() >= 2L);

            Timer errTimer = meterRegistry.find("zettuce.command.duration")
                    .tag("command", "NO_SUCH_OBS_CMD")
                    .tag("outcome", "error")
                    .timer();
            assertNotNull(errTimer);
            assertEquals(1L, errTimer.count());

            Gauge maxPool = meterRegistry.find("zettuce.pool.max").tag("pool", "main").gauge();
            assertNotNull(maxPool);
            assertEquals(4.0, maxPool.value());

            List<SpanData> spans = spanExporter.getFinishedSpanItems();
            assertTrue(spans.stream().anyMatch(s ->
                    s.getKind() == SpanKind.CLIENT
                            && "SET".equals(s.getName())
                            && "valkey".equals(s.getAttributes().get(AttributeKey.stringKey("db.system")))
                            && "127.0.0.1".equals(s.getAttributes().get(AttributeKey.stringKey("server.address")))
                            && Long.valueOf(port).equals(s.getAttributes().get(AttributeKey.longKey("server.port")))));

            assertTrue(spans.stream().anyMatch(s ->
                    "VALKEY BATCH".equals(s.getName())
                            && Long.valueOf(2L).equals(s.getAttributes().get(AttributeKey.longKey("db.operation.batch.size")))));

            assertTrue(spans.stream().anyMatch(s ->
                    "NO_SUCH_OBS_CMD".equals(s.getName())
                            && s.getStatus().getStatusCode() == StatusCode.ERROR
                            && !s.getEvents().isEmpty()));

            assertTrue(latencyRecorder.globalHistogram().snapshot().count() >= 4L);
            assertEquals(1L, latencyRecorder.totalErrors());
        } finally {
            tracerProvider.close();
        }
    }

    @Test
    void compositeListenerIsolatesThrowingDelegatesAndSupportsMultipleRegistries() {
        SimpleMeterRegistry reg1 = new SimpleMeterRegistry();
        SimpleMeterRegistry reg2 = new SimpleMeterRegistry();
        ZettuceMicrometerBinder binder = new ZettuceMicrometerBinder();
        binder.bindTo(reg1);
        binder.bindTo(reg2);

        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        SdkTracerProvider tp = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        OpenTelemetrySdk otel = OpenTelemetrySdk.builder().setTracerProvider(tp).build();
        ZettuceOpenTelemetryListener otelListener = new ZettuceOpenTelemetryListener(otel);

        CommandListener broken = new CommandListener() {
            @Override
            public Object onCommandStart(CommandContext ctx) {
                throw new RuntimeException("boom-start");
            }

            @Override
            public void onCommandSuccess(CommandContext ctx, Object token, long durationNanos) {
                throw new RuntimeException("boom-success");
            }

            @Override
            public void onCommandError(CommandContext ctx, Object token, long durationNanos, Throwable error) {
                throw new RuntimeException("boom-error");
            }
        };

        RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                .transport(RdmaConnectionOptions.Transport.TCP)
                .commandListener(new CompositeCommandListener(otelListener, broken, binder))
                .build();

        try (ValkeyRdmaPool pool = ValkeyRdmaClient.create("127.0.0.1", port, opts).createPool(2)) {
            try (ValkeyRdmaConnection c = pool.borrow()) {
                assertEquals("PONG", c.ping());
            }
            assertEquals(1, exporter.getFinishedSpanItems().size());
            assertNotNull(reg1.find("zettuce.command.duration").tag("command", "PING").timer());
            assertNotNull(reg2.find("zettuce.command.duration").tag("command", "PING").timer());
        } finally {
            tp.close();
        }
    }

}
