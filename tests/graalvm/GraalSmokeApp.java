import ai.intellistream.zettuce.Credentials;
import ai.intellistream.zettuce.LatencyHistogram;
import ai.intellistream.zettuce.RdmaConnectionOptions;
import ai.intellistream.zettuce.RdmaNative;
import ai.intellistream.zettuce.TlsOptions;
import ai.intellistream.zettuce.ValkeyRdmaBatch;
import ai.intellistream.zettuce.ValkeyRdmaClient;
import ai.intellistream.zettuce.ValkeyRdmaConnection;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Minimal GraalVM Native Image smoke test exercising Panama FFM downcalls, credential-provider upcall stub,
 * pipelined batching, TLS, and pure-Java fallback inside a compiled native executable.
 */
public final class GraalSmokeApp {

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: GraalSmokeApp <tcp-port> [tls-port ca-cert-file]");
            System.exit(2);
        }
        int tcpPort = Integer.parseInt(args[0]);
        int tlsPort = args.length >= 2 ? Integer.parseInt(args[1]) : 0;
        String caCert = args.length >= 3 ? args[2] : null;
        boolean fallbackMode = Boolean.getBoolean("zettuce.force.java.fallback");

        // Verify native FFM actually initialized when fallback mode is not requested.
        if (!fallbackMode && !RdmaNative.isNativeAvailable()) {
            throw new AssertionError(
                    "Native FFM backend failed to initialize in non-fallback mode",
                    RdmaNative.nativeUnavailabilityCause());
        }

        // 1. Standard TCP + dynamic CredentialsProvider upcall + batch + LatencyHistogram
        AtomicInteger credCalls = new AtomicInteger();
        RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                .transport(RdmaConnectionOptions.Transport.TCP)
                .ioTimeout(Duration.ofSeconds(3))
                .credentialsProvider(() -> {
                    credCalls.incrementAndGet();
                    return Credentials.of("default", "");
                })
                .build();

        LatencyHistogram hist = new LatencyHistogram();
        try (ValkeyRdmaPool pool = ValkeyRdmaClient.create("127.0.0.1", tcpPort, opts).createPool(2)) {
            try (ValkeyRdmaConnection c = pool.borrow()) {
                long t0 = System.nanoTime();
                String pong = c.ping();
                hist.recordNanos(System.nanoTime() - t0);
                if (!"PONG".equals(pong)) {
                    throw new AssertionError("Expected PONG, got " + pong);
                }
                c.set("graal:k1", "native-ok");
                String got = c.get("graal:k1");
                if (!"native-ok".equals(got)) {
                    throw new AssertionError("Expected native-ok, got " + got);
                }
                ValkeyRdmaBatch b = c.batch();
                b.set("graal:b1", "bv1");
                b.get("graal:b1");
                List<Object> res = b.execute();
                if (res.size() != 2 || !"OK".equals(res.get(0)) || !"bv1".equals(res.get(1))) {
                    throw new AssertionError("Unexpected batch result: " + res);
                }
            }
        }
        if (credCalls.get() < 1) {
            throw new AssertionError("CredentialsProvider upcall was never invoked");
        }
        if (hist.snapshot().count() != 1L) {
            throw new AssertionError("Histogram count mismatch");
        }

        // 2. Optional TLS smoke test
        if (tlsPort > 0 && caCert != null) {
            RdmaConnectionOptions tlsOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .tls(TlsOptions.builder()
                            .enabled(true)
                            .caCertFile(caCert)
                            .verifyMode(TlsOptions.VerifyMode.FULL)
                            .build())
                    .build();
            try (ValkeyRdmaConnection tc = ValkeyRdmaClient.create("127.0.0.1", tlsPort, tlsOpts).connect()) {
                if (!"PONG".equals(tc.ping())) {
                    throw new AssertionError("TLS PING failed");
                }
            }
        }

        System.out.println("GRAAL_SMOKE_OK fallback=" + fallbackMode + " nativeAvailable=" + RdmaNative.isNativeAvailable());
    }

}
