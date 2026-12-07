package ai.intellistream.zettuce;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Zero-dependency accuracy, boundary, fragmentation, binary-safety, and chaos test suite for zettuce-java.
 */
public class ZettuceAccuracyTests {

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && "--se2-probe".equals(args[0])) {
            System.out.println("SE2_NATIVE_OK=" + RdmaNative.isNativeAvailable());
            return;
        }
        System.out.println("=== Zettuce-Java Accuracy & Chaos Test Suite ===");
        testCrc16Exhaustive();

        try (EmbeddedMockValkeyTcpServer tcpServer = new EmbeddedMockValkeyTcpServer()) {
            testTcpAndAutoMode(tcpServer.port());
            testPureJavaTcpFallback(tcpServer.port());
            testPoolAsyncCommandsOnBlockingExecutor(tcpServer.port());
        }
        testPhase2RetriesAndTransactions();
        testPhase3ClusterThreadSafety();
        testPhase4LifecycleAndBatches();
        testPhase5Security();
        testPhase6Pools();
        testPhase7ClientBugs();
        testPhase8Performance();
        testPhase1TlsAndCredentialRotation();
        testPhase2ReadFromAndLiveSentinelFailover();
        testPhase3ClusterScaling();
        testPhase4ObservabilityAndClientCache();
        testPhase5CommandsAndCodecs();
        testServerOperationalErrorsAndFaultResilience();
        testOptimizationRegressions();

        if (!Zettuce.isAvailable()) {
            System.out.println("  [SKIP] Live RDMA tests (RDMA unavailable)");
            return;
        }
        String host = detectRdmaIp();
        if (host == null) {
            System.out.println("  [SKIP] Live RDMA tests (no active RDMA interface)");
            return;
        }
        Path bin = findMockServer();
        if (bin == null) {
            throw new IllegalStateException("rdma_mock_valkey_server not found");
        }

        int port = 16640;
        Process srv = startServer(bin, host, port);
        try {
            testBinaryEmptyVsNullAndUtf8(host, port);
            testFragmentedRxAnd16KbWrapAround(host, port);
            testAbruptQpDropAutoReconnect(host, port);
            testConcurrentPoolAtomicIncrUnderDropAll(host, port);
            System.out.println("=== ALL ZETTUCE-JAVA TESTS PASSED ===");
        } finally {
            stopServer(srv);
        }
    }

    private static void testCrc16Exhaustive() {
        check("slot(foo)==12182", Zettuce.keySlot("foo") == 12182);
        check("slot(123456789)", Zettuce.keySlot("123456789") == (0x31C3 & 0x3FFF));
        check("hash-tag match", Zettuce.keySlot("u:{42}:a") == Zettuce.keySlot("u:{42}:b"));
        check("empty tag hashes full key", Zettuce.keySlot("a{}b") != Zettuce.keySlot(""));
        boolean[] seen = new boolean[16384];
        int unique = 0;
        for (int i = 0; i < 200_000 && unique < 16384; i++) {
            String k = "java-slot-" + i;
            int s = Zettuce.keySlot(k);
            int javaSlot = ValkeyRdmaClusterClient.keySlotJava(k.getBytes(StandardCharsets.UTF_8));
            check("native/java CRC16 parity", s == javaSlot);
            if (!seen[s]) {
                seen[s] = true;
                unique++;
            }
        }
        check("all 16384 slots reachable", unique == 16384);
        check("java hash-tag parity",
                ValkeyRdmaClusterClient.keySlotJava("u:{42}:a".getBytes(StandardCharsets.UTF_8))
                        == ValkeyRdmaClusterClient.keySlotJava("u:{42}:b".getBytes(StandardCharsets.UTF_8)));
        if (RdmaNative.isNativeAvailable()) {
            String[] edgeKeys = { "", "{}", "a{}b", "{a}b", "a{b", "a}b", "{tag}", "pre:{tag}:post",
                    "é{tag}", "{é}", "prefix:{🔥}:suffix", "café", "日本語:{鍵}:テスト" };
            try (java.lang.foreign.Arena a = java.lang.foreign.Arena.ofConfined()) {
                for (String ek : edgeKeys) {
                    byte[] eb = ek.getBytes(StandardCharsets.UTF_8);
                    java.lang.foreign.MemorySegment seg = a.allocate(Math.max(1, eb.length));
                    if (eb.length > 0) {
                        java.lang.foreign.MemorySegment.copy(eb, 0, seg, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, eb.length);
                    }
                    int cSlot = RdmaEngineNative.keySlot(seg, eb.length);
                    check("C vs Java keySlot parity for '" + ek + "'", ValkeyRdmaClusterClient.keySlot(ek) == cSlot);
                }
            }
        }
        System.out.println("  [PASS] testCrc16Exhaustive (all 16,384 slots + C/Java Unicode & hash-tag parity covered)");
    }

    private static void testTcpAndAutoMode(int port) {
        if (Boolean.getBoolean("zettuce.disable.rdma")) {
            check("native engine available even without RDMA verbs", Zettuce.isNativeAvailable());
            check("RDMA verbs reported unavailable when disabled", !Zettuce.isRdmaAvailable() && !Zettuce.isAvailable());
            boolean rdmaThrew = false;
            try (ValkeyRdmaConnection ignored = Zettuce.connect("127.0.0.1", port, RdmaConnectionOptions.defaults())) {
                // should fail because RDMA verbs are disabled
            } catch (RdmaException expected) {
                rdmaThrew = true;
            }
            check("explicit Transport.RDMA throws RdmaException when RDMA unavailable", rdmaThrew);
        }

        try (ValkeyRdmaConnection tcp = Zettuce.connectTcp("127.0.0.1", port)) {
            check("TCP activeTransport", tcp.activeTransport() == RdmaConnectionOptions.Transport.TCP);
            check("TCP PING", "PONG".equals(tcp.ping()));
            check("TCP SET", "OK".equals(tcp.set("tcp:k1", "v1")));
            check("TCP GET", "v1".equals(tcp.get("tcp:k1")));
            check("TCP pingBurst", tcp.pingBurst(8) == 8);
        }

        try (ValkeyRdmaConnection auto = Zettuce.connectAuto("127.0.0.1", 1, port)) {
            check("AUTO falls back to TCP", auto.activeTransport() == RdmaConnectionOptions.Transport.TCP);
            check("AUTO PING", "PONG".equals(auto.ping()));
            check("AUTO GET", "v1".equals(auto.get("tcp:k1")));
        }
        System.out.println("  [PASS] testTcpAndAutoMode (rdmaAvailable=" + Zettuce.isRdmaAvailable()
                + ", nativeAvailable=" + Zettuce.isNativeAvailable() + ")");
    }

    private static void testPureJavaTcpFallback(int port) {
        String prev = System.getProperty("zettuce.force.java.fallback");
        System.setProperty("zettuce.force.java.fallback", "true");
        try {
            boolean rdmaRejected = false;
            try (ValkeyRdmaConnection ignored = Zettuce.connect("127.0.0.1", port, RdmaConnectionOptions.defaults())) {
                // explicit RDMA must fail in pure-Java fallback mode
            } catch (RdmaException expected) {
                rdmaRejected = true;
            }
            check("fallback rejects explicit RDMA", rdmaRejected);

            RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.AUTO)
                    .tcpFallbackPort(port)
                    .respVersion(3)
                    .clientName("java-fallback-test")
                    .build();
            try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", 1, opts)) {
                check("fallback activeTransport == TCP", c.activeTransport() == RdmaConnectionOptions.Transport.TCP);
                check("fallback PING", "PONG".equals(c.ping()));
                check("fallback SET", "OK".equals(c.set("fb:k", "hello")));
                check("fallback GET", "hello".equals(c.get("fb:k")));
                check("fallback GET missing", c.get("fb:missing") == null);
                check("fallback SETEX", "OK".equals(c.setEx("fb:ttl", 30, "v")));
                check("fallback SETNX existing", !c.setNx("fb:k", "other"));
                check("fallback SETNX fresh", c.setNx("fb:nx", "first"));
                check("fallback INCRBY", c.incrBy("fb:cnt", 5) == 5L);
                check("fallback INCR", c.incr("fb:cnt") == 6L);
                check("fallback HSET", c.hset("fb:h", "f1", "v1") == 1L);
                check("fallback HGET", "v1".equals(c.hget("fb:h", "f1")));
                check("fallback HGETALL", "v1".equals(c.hgetAll("fb:h").get("f1")));
                check("fallback MSET", "OK".equals(c.mset(Map.of("fb:m1", "a", "fb:m2", "b"))));
                check("fallback MGET", List.of("a", "b").equals(c.mget("fb:m1", "fb:m2")));

                byte[] binKey = new byte[] { 'b', 0, '\r', '\n', '$', (byte) 0xFF };
                byte[] binVal = new byte[] { 0, 1, 2, '\r', '\n', '-', 'E', 'R', 'R', (byte) 0xFE };
                check("fallback setBytes", "OK".equals(c.setBytes(binKey, binVal)));
                check("fallback getBytes exact", Arrays.equals(binVal, c.getBytes(binKey)));

                check("fallback MULTI", "OK".equals(c.multi()));
                check("fallback inTransaction", c.inTransaction());
                c.execute("SET", "fb:tx", "txval");
                c.execute("GET", "fb:tx");
                List<Object> txRes = c.exec();
                check("fallback !inTransaction", !c.inTransaction());
                check("fallback EXEC result", txRes.size() == 2 && "txval".equals(txRes.get(1)));

                ValkeyRdmaBatch batch = c.batch();
                batch.ping().set("fb:b1", "bv1").get("fb:b1");
                List<Object> batchRes = batch.execute();
                check("fallback batch size", batchRes.size() == 3);
                check("fallback batch values", "PONG".equals(batchRes.get(0)) && "bv1".equals(batchRes.get(2)));
                check("fallback pingBurst", c.pingBurst(12) == 12);

                c.reconnect();
                check("fallback post-reconnect GET", "bv1".equals(c.get("fb:b1")));
                check("fallback DEL", c.del("fb:b1") == 1L);
                ValkeyRdmaConnection.Metrics m = c.metrics();
                check("fallback metrics tracked", m.commandsTotal() > 15 && m.reconnects() == 1 && m.txBytes() > 0);
            }
            System.out.println("  [PASS] testPureJavaTcpFallback (RESP2/3, binary, MULTI/EXEC, batch, reconnect, metrics)");
        } finally {
            if (prev == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prev);
            }
        }
    }

    private static void testPoolAsyncCommandsOnBlockingExecutor(int port) throws Exception {
        AtomicInteger threadIds = new AtomicInteger();
        ExecutorService blockingExec = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "zettuce-blocking-" + threadIds.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        String callerThread = Thread.currentThread().getName();
        Set<String> workerThreads = ConcurrentHashMap.newKeySet();

        try (ValkeyRdmaPool pool = Zettuce.pool("127.0.0.1", port, 4, RdmaConnectionOptions.tcp())) {
            ValkeyRdmaAsyncCommands async = pool.async(blockingExec);
            check("async PING", "PONG".equals(async.ping().get(5, TimeUnit.SECONDS)));
            check("async SET", "OK".equals(async.set("async:k", "val").get(5, TimeUnit.SECONDS)));
            check("async GET", "val".equals(async.get("async:k").get(5, TimeUnit.SECONDS)));

            int n = 64;
            List<CompletableFuture<Long>> futs = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                futs.add(async.withConnection(conn -> {
                    workerThreads.add(Thread.currentThread().getName());
                    return conn.incr("async:counter");
                }));
            }
            Set<Long> vals = new HashSet<>();
            for (CompletableFuture<Long> f : futs) {
                vals.add(f.get(10, TimeUnit.SECONDS));
            }
            check("64 unique concurrent async INCRs", vals.size() == n);
            check("never executed on caller thread", !workerThreads.contains(callerThread));
            for (String tn : workerThreads) {
                check("executed on blocking executor thread: " + tn, tn.startsWith("zettuce-blocking-"));
            }

            List<Object> batchRes = async.executeBatch(b -> b.set("async:b", "ok").get("async:b")).get(5, TimeUnit.SECONDS);
            check("async executeBatch", batchRes.size() == 2 && "ok".equals(batchRes.get(1)));

            ValkeyRdmaPool.PoolMetrics pm = async.poolMetrics();
            check("zero active permits leaked", pm.active() == 0);
            check("pool borrowed total >= 64", pm.borrowedTotal() >= n);

            pool.close();
            boolean failedAfterClose = false;
            try {
                async.ping().join();
            } catch (Exception expected) {
                failedAfterClose = true;
            }
            check("async on closed pool fails cleanly", failedAfterClose);
        } finally {
            blockingExec.shutdownNow();
        }
        System.out.println("  [PASS] testPoolAsyncCommandsOnBlockingExecutor (64 concurrent futures off caller thread)");
    }

    private static Process startFakeRespServer(int[] outPort) throws Exception {
        return startFakeRespServerTls(outPort, null, null, null, null);
    }

    private static Process startFakeRespServerTls(int[] outPort, String tlsCert, String tlsKey, String tlsCa,
            String requireAuth) throws Exception {
        Path script = Path.of("tests/fake_resp_server.py");
        if (!Files.exists(script)) {
            script = Path.of("../tests/fake_resp_server.py");
        }
        List<String> cmd = new ArrayList<>();
        cmd.add("python3");
        cmd.add(script.toAbsolutePath().toString());
        cmd.add("--host");
        cmd.add("127.0.0.1");
        cmd.add("--port");
        cmd.add("0");
        if (tlsCert != null && tlsKey != null) {
            cmd.add("--tls-cert");
            cmd.add(tlsCert);
            cmd.add("--tls-key");
            cmd.add(tlsKey);
        }
        if (tlsCa != null) {
            cmd.add("--tls-ca");
            cmd.add(tlsCa);
        }
        if (requireAuth != null) {
            cmd.add("--require-auth");
            cmd.add(requireAuth);
        }
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
        String line = br.readLine();
        if (line == null || !line.startsWith("FAKE_RESP_SERVER_READY ")) {
            p.destroyForcibly();
            throw new IllegalStateException("fake_resp_server failed to start: " + line);
        }
        String[] parts = line.trim().split("\\s+");
        outPort[0] = Integer.parseInt(parts[2]);
        return p;
    }

    private static Process startFakeRespServerUnix(Path unixPath) throws Exception {
        Path script = Path.of("tests/fake_resp_server.py");
        if (!Files.exists(script)) {
            script = Path.of("../tests/fake_resp_server.py");
        }
        ProcessBuilder pb = new ProcessBuilder("python3", script.toAbsolutePath().toString(),
                "--unix", unixPath.toAbsolutePath().toString());
        pb.redirectErrorStream(true);
        Process p = pb.start();
        BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
        String line = br.readLine();
        if (line == null || !line.startsWith("FAKE_RESP_SERVER_READY ")) {
            p.destroyForcibly();
            throw new IllegalStateException("fake_resp_server unix failed to start: " + line);
        }
        return p;
    }

    private static void testPhase2RetriesAndTransactions() throws Exception {
        int[] portHolder = new int[1];
        Process fakeSrv = startFakeRespServer(portHolder);
        int port = portHolder[0];
        try {
            RdmaConnectionOptions ctlOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();
            try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, ctlOpts)) {
                // RT-1: SAFE_ONLY and NONE must NEVER duplicate INCR, LPUSH, or HSET on drop or late reply.
                for (RdmaConnectionOptions.RetryPolicy pol : new RdmaConnectionOptions.RetryPolicy[] {
                        RdmaConnectionOptions.RetryPolicy.SAFE_ONLY, RdmaConnectionOptions.RetryPolicy.NONE }) {
                    ctl.execute("FAKE", "RESET");
                    RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .retryPolicy(pol)
                            .ioTimeout(Duration.ofMillis(250))
                            .build();
                    try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", port, opts)) {
                        // Drop after apply: INCR, LPUSH, HSET (native sends INCR, pure-Java sends INCRBY)
                        ctl.execute("FAKE", "APPLY_AND_DROP", "*");
                        boolean failed = false;
                        try { c.incr("rt1:incr:" + pol); } catch (RdmaException expected) { failed = true; }
                        check("RT-1 INCR fails on drop (" + pol + ")", failed);
                        check("RT-1 INCR applied once (" + pol + ")", "1".equals(ctl.get("rt1:incr:" + pol)));

                        ctl.execute("FAKE", "APPLY_AND_DROP", "LPUSH");
                        failed = false;
                        try { c.lpush("rt1:list:" + pol, "item1"); } catch (RdmaException expected) { failed = true; }
                        check("RT-1 LPUSH fails on drop (" + pol + ")", failed);
                        check("RT-1 LPUSH applied once (" + pol + ")", Long.valueOf(1L).equals(ctl.execute("LLEN", "rt1:list:" + pol)));

                        ctl.execute("FAKE", "APPLY_AND_DROP", "HSET");
                        failed = false;
                        try { c.hset("rt1:h:" + pol, "f", "v"); } catch (RdmaException expected) { failed = true; }
                        check("RT-1 HSET fails on drop (" + pol + ")", failed);
                        check("RT-1 HSET count==1 (" + pol + ")", Long.valueOf(1L).equals(ctl.execute("FAKE", "COUNT", "HSET")));

                        // Late reply after timeout: LPUSH applied once
                        ctl.execute("FAKE", "DELAY_REPLY", "600", "LPUSH");
                        failed = false;
                        try { c.lpush("rt1:late:" + pol, "x"); } catch (RdmaException expected) { failed = true; }
                        check("RT-1 late LPUSH fails on timeout (" + pol + ")", failed);
                        check("RT-1 late LPUSH applied once (" + pol + ")", Long.valueOf(1L).equals(ctl.execute("LLEN", "rt1:late:" + pol)));

                        // Under NONE, even HGET and pingBurst must NOT retry mid-flight
                        if (pol == RdmaConnectionOptions.RetryPolicy.NONE) {
                            ctl.execute("FAKE", "APPLY_AND_DROP", "HGET");
                            failed = false;
                            try { c.hget("rt1:h:" + pol, "f"); } catch (RdmaException expected) { failed = true; }
                            check("RT-1 HGET does not retry under NONE", failed);

                            ctl.execute("FAKE", "APPLY_AND_DROP", "PING");
                            failed = false;
                            try { c.pingBurst(1); } catch (RdmaException expected) { failed = true; }
                            check("RT-1 pingBurst does not retry under NONE", failed);
                        }
                    }
                }

                // RT-2: Cluster client honours retry policy (native only).
                if (RdmaNative.isNativeAvailable()) {
                    ctl.execute("FAKE", "RESET");
                    RdmaConnectionOptions clOpts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .retryPolicy(RdmaConnectionOptions.RetryPolicy.SAFE_ONLY)
                            .ioTimeout(Duration.ofSeconds(2))
                            .build();
                    try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, clOpts)) {
                        ctl.execute("FAKE", "APPLY_AND_DROP", "INCRBY");
                        boolean failed = false;
                        try { cl.incrBy("rt2:jcnt", 1); } catch (RdmaException expected) { failed = true; }
                        check("RT-2 Java cluster INCRBY fails on drop under SAFE_ONLY", failed);
                        check("RT-2 Java cluster INCRBY applied once", "1".equals(ctl.get("rt2:jcnt")));
                    }
                }

                // RT-3 (D2): Never continue MULTI or WATCH on a new connection.
                ctl.execute("FAKE", "RESET");
                RdmaConnectionOptions txOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.ALWAYS)
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();
                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", port, txOpts)) {
                    c.multi();
                    ctl.execute("FAKE", "DROP_NEXT", "SET");
                    boolean f1 = false, f2 = false, f3 = false;
                    try { c.set("rt3:a", "1"); } catch (RdmaException expected) { f1 = true; }
                    try { c.set("rt3:b", "2"); } catch (RdmaException expected) { f2 = true; }
                    check("RT-3 dropped MULTI cmd fails", f1);
                    check("RT-3 subsequent cmd in broken MULTI fails", f2);
                    check("RT-3 key a not committed", ctl.get("rt3:a") == null);
                    check("RT-3 key b not committed", ctl.get("rt3:b") == null);
                    try { c.discard(); } catch (RdmaException expected) { f3 = true; }
                    check("RT-3 DISCARD fails and clears broken tx state", f3);
                    check("RT-3 plain SET works after DISCARD", "OK".equals(c.set("rt3:c", "3")));
                    check("RT-3 key c stored", "3".equals(ctl.get("rt3:c")));

                    // Repeat with WATCH and no MULTI
                    c.execute("WATCH", "rt3:c");
                    ctl.execute("FAKE", "DROP_NEXT", "GET");
                    boolean w1 = false, w2 = false, w3 = false;
                    try { c.get("rt3:c"); } catch (RdmaException expected) { w1 = true; }
                    try { c.set("rt3:after_watch", "bad"); } catch (RdmaException expected) { w2 = true; }
                    check("RT-3 dropped WATCH cmd fails", w1);
                    check("RT-3 subsequent cmd after WATCH drop fails", w2);
                    check("RT-3 key after WATCH drop not committed", ctl.get("rt3:after_watch") == null);
                    try { c.discard(); } catch (RdmaException expected) { w3 = true; }
                    check("RT-3 DISCARD clears WATCH drop state", w3);
                    check("RT-3 plain SET works after WATCH DISCARD", "OK".equals(c.set("rt3:ok", "yes")));

                    // Dropped EXEC under ALWAYS must NOT retry EXEC on a fresh connection.
                    ctl.execute("FAKE", "CLEAR_LOG");
                    c.multi();
                    c.set("rt3:exec_k", "exec_v");
                    ctl.execute("FAKE", "APPLY_AND_DROP", "EXEC");
                    boolean execFailed = false;
                    try { c.exec(); } catch (RdmaException expected) { execFailed = true; }
                    check("RT-3 dropped EXEC fails with transport error under ALWAYS", execFailed);
                    check("RT-3 dropped EXEC sent exactly once", Long.valueOf(1L).equals(ctl.execute("FAKE", "COUNT", "EXEC")));
                    check("RT-3 plain SET works after failed EXEC", "OK".equals(c.set("rt3:after_exec", "ok")));

                    // Batched MULTI/EXEC/WATCH tracking (exercises both C engine and pure-Java fallback).
                    c.execute("WATCH", "rt3:after_exec");
                    c.batch().command("MULTI").set("rt3:btx", "1").command("EXEC").execute();
                    check("RT-3 batched MULTI+EXEC clears WATCH", !c.hasWatch() && !c.inTransaction());

                    c.batch().command("MULTI").execute();
                    check("RT-3 batched MULTI sets inTransaction", c.inTransaction());
                    ctl.execute("FAKE", "DROP_NEXT", "SET");
                    boolean bf1 = false, bf2 = false, bf3 = false;
                    try { c.set("rt3:ba", "1"); } catch (RdmaException expected) { bf1 = true; }
                    try { c.set("rt3:bb", "2"); } catch (RdmaException expected) { bf2 = true; }
                    check("RT-3 batched MULTI drop fails cmd", bf1);
                    check("RT-3 batched MULTI drop blocks next cmd", bf2);
                    try { c.discard(); } catch (RdmaException expected) { bf3 = true; }
                    check("RT-3 batched MULTI DISCARD clears state", bf3);
                    check("RT-3 plain SET works after batched MULTI DISCARD", "OK".equals(c.set("rt3:bc", "3")));
                }
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase2RetriesAndTransactions (RT-1, RT-2, RT-3)");
    }

    private static void testPhase3ClusterThreadSafety() throws Exception {
        if (!RdmaNative.isNativeAvailable()) {
            return;
        }
        int[] portOut = new int[1];
        Process fakeSrv = startFakeRespServer(portOut);
        int port = portOut[0];
        try {
            RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(5))
                    .build();
            try (ValkeyRdmaClusterClient cluster = ValkeyRdmaClusterClient.connect("127.0.0.1", port, opts)) {
                String[] keys = new String[8];
                String[] vals = new String[8];
                for (int t = 0; t < 8; t++) {
                    keys[t] = "jcl1:k" + t;
                    int sz = (t % 2 == 0) ? 3 * 1024 : 900 * 1024;
                    StringBuilder sb = new StringBuilder(sz);
                    char base = (char) ('A' + t);
                    for (int i = 0; i < sz; i++) {
                        sb.append((char) (base + (i % 13)));
                    }
                    vals[t] = sb.toString();
                    check("CL-1 Java seed key " + t, "OK".equals(cluster.set(keys[t], vals[t])));
                }
                cluster.execute("jcl1:list", "LPUSH", "jcl1:list", "three", "two", "one");

                ExecutorService pool = Executors.newFixedThreadPool(8);
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < 8; t++) {
                    final int tid = t;
                    final int iters = (vals[tid].length() > 100_000) ? 20 : 80;
                    futures.add(pool.submit(() -> {
                        for (int i = 0; i < iters; i++) {
                            String got = cluster.get(keys[tid]);
                            if (!vals[tid].equals(got)) {
                                throw new AssertionError("CL-1 Java GET mismatch tid=" + tid + " iter=" + i
                                        + " gotLen=" + (got == null ? -1 : got.length()));
                            }
                            if ((i & 7) == 0) {
                                Object res = cluster.execute("jcl1:list", "LRANGE", "jcl1:list", "0", "-1");
                                if (!List.of("one", "two", "three").equals(res)) {
                                    throw new AssertionError("CL-1 Java LRANGE mismatch: " + res);
                                }
                            }
                        }
                    }));
                }
                for (Future<?> f : futures) {
                    f.get(30, TimeUnit.SECONDS);
                }
                pool.shutdown();
            }

            // Also verify rc < 0 transport error text is populated from caller-owned out_reply and freed cleanly.
            RdmaConnectionOptions noRetryOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .retryPolicy(RdmaConnectionOptions.RetryPolicy.NONE)
                    .ioTimeout(Duration.ofSeconds(2))
                    .build();
            try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port,
                    RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP).build());
                 ValkeyRdmaClusterClient cluster = ValkeyRdmaClusterClient.connect("127.0.0.1", port, noRetryOpts)) {
                ctl.execute("FAKE", "APPLY_AND_DROP", "GET");
                String errMsg = null;
                try {
                    cluster.execute("jcl1:err", "GET", "jcl1:err");
                } catch (RdmaException e) {
                    errMsg = e.getMessage();
                }
                check("CL-1 Java rc<0 error text populated",
                        errMsg != null && errMsg.startsWith("Cluster exec failed: ") && errMsg.length() > "Cluster exec failed: ".length());
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase3ClusterThreadSafety (CL-1: 8 threads x 3KB/900KB + arrays)");
    }

    private static void testPhase4LifecycleAndBatches() throws Exception {
        int[] portOut = new int[1];
        Process fakeSrv = startFakeRespServer(portOut);
        int port = portOut[0];
        try {
            RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(10))
                    .build();

            if (RdmaNative.isNativeAvailable()) {
                // LC-1a: Closing ValkeyRdmaPubSub while another thread is blocked in poll() wakes cleanly with zero JVM crash.
                ValkeyRdmaPubSub sub = ValkeyRdmaPubSub.connect("127.0.0.1", port, tcpOpts);
                sub.subscribe("lc1:java:ch");
                long t0 = System.nanoTime();
                Thread closer = new Thread(() -> {
                    try {
                        Thread.sleep(80);
                    } catch (InterruptedException ignored) {
                    }
                    sub.close();
                });
                closer.start();
                boolean pollThrew = false;
                try {
                    sub.poll(10_000);
                } catch (RdmaException expected) {
                    pollThrew = true;
                }
                closer.join(3000);
                long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                check("LC-1 PubSub close during poll threw RdmaException", pollThrew);
                check("LC-1 PubSub close woke promptly (" + elapsedMs + "ms)", elapsedMs < 1500);

                // LC-1b: Closing ValkeyRdmaClusterClient during a slow command wakes cleanly without UAF.
                try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                    ValkeyRdmaClusterClient cluster = ValkeyRdmaClusterClient.connect("127.0.0.1", port, tcpOpts);
                    ctl.execute("FAKE", "DELAY_REPLY", "5000", "GET", "1");
                    long ct0 = System.nanoTime();
                    Thread cCloser = new Thread(() -> {
                        try {
                            Thread.sleep(80);
                        } catch (InterruptedException ignored) {
                        }
                        cluster.close();
                    });
                    cCloser.start();
                    boolean cThrew = false;
                    try {
                        cluster.get("lc1:slow");
                    } catch (RdmaException expected) {
                        cThrew = true;
                    }
                    cCloser.join(3000);
                    long celapsed = (System.nanoTime() - ct0) / 1_000_000L;
                    check("LC-1 Cluster close during slow GET threw RdmaException", cThrew);
                    check("LC-1 Cluster close woke promptly (" + celapsed + "ms)", celapsed < 1500);
                }
            }

            // LC-1c: Closing ValkeyRdmaConnection (native or pure-Java fallback) during a slow command wakes cleanly.
            try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                ValkeyRdmaConnection slowConn = Zettuce.connect("127.0.0.1", port, tcpOpts);
                ctl.execute("FAKE", "DELAY_REPLY", "5000", "GET", "1");
                long ct0 = System.nanoTime();
                Thread connCloser = new Thread(() -> {
                    try {
                        Thread.sleep(80);
                    } catch (InterruptedException ignored) {
                    }
                    slowConn.close();
                });
                connCloser.start();
                boolean connThrew = false;
                try {
                    slowConn.get("lc1:conn_slow");
                } catch (RdmaException expected) {
                    connThrew = true;
                }
                connCloser.join(3000);
                long celapsed = (System.nanoTime() - ct0) / 1_000_000L;
                check("LC-1 Connection close during slow GET threw RdmaException", connThrew);
                check("LC-1 Connection close woke promptly (" + celapsed + "ms)", celapsed < 1500);

                // LC-1d: Stress close() racing with short completing PINGs (native + pure-Java fallback; no UAF or NPE).
                for (int iter = 0; iter < 40; iter++) {
                    ValkeyRdmaConnection raceConn = Zettuce.connect("127.0.0.1", port, tcpOpts);
                    Thread tClose = new Thread(raceConn::close);
                    Throwable[] unexpected = new Throwable[1];
                    Thread tCmd = new Thread(() -> {
                        try {
                            for (int k = 0; k < 5; k++) {
                                raceConn.ping();
                            }
                        } catch (RdmaException expected) {
                            // Expected when close() wins the race.
                        } catch (Throwable t) {
                            unexpected[0] = t;
                        }
                    });
                    tCmd.start();
                    tClose.start();
                    tCmd.join(3000);
                    tClose.join(3000);
                    check("LC-1d race iteration " + iter + " had no unexpected exception: " + unexpected[0],
                            unexpected[0] == null);
                }
                if (RdmaNative.isNativeAvailable()) {
                    for (int iter = 0; iter < 20; iter++) {
                        ValkeyRdmaClusterClient raceCl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, tcpOpts);
                        Thread tClose = new Thread(raceCl::close);
                        Throwable[] unexpected = new Throwable[1];
                        Thread tCmd = new Thread(() -> {
                            try {
                                for (int k = 0; k < 5; k++) {
                                    raceCl.get("lc1:race");
                                }
                            } catch (RdmaException expected) {
                                // Expected when close() wins the race.
                            } catch (Throwable t) {
                                unexpected[0] = t;
                            }
                        });
                        tCmd.start();
                        tClose.start();
                        tCmd.join(3000);
                        tClose.join(3000);
                        check("LC-1d cluster race iteration " + iter + " had no unexpected exception: " + unexpected[0],
                                unexpected[0] == null);
                    }
                }

                // LC-4: Abandoned batches in AsyncCommands.executeBatch, pool.release, and overlapping batch invalidation.
                try (ValkeyRdmaPool pool = ValkeyRdmaClient.create("127.0.0.1", port, tcpOpts).createPool(1)) {
                    ValkeyRdmaAsyncCommands async = pool.async();
                    boolean builderFailed = false;
                    try {
                        async.executeBatch(b -> {
                            b.set("lc4:abandoned", "should-not-run");
                            throw new IllegalStateException("builder boom");
                        }).get(5, TimeUnit.SECONDS);
                    } catch (Exception expected) {
                        builderFailed = true;
                    }
                    check("LC-4 executeBatch propagated builder failure", builderFailed);
                    check("LC-4 pool connection healthy after failed executeBatch",
                            "PONG".equals(async.ping().get(5, TimeUnit.SECONDS)));
                    check("LC-4 abandoned executeBatch SET was never flushed", ctl.get("lc4:abandoned") == null);

                    // Abandoned batch on manual borrow + release
                    ValkeyRdmaConnection borrowed = pool.borrow();
                    ValkeyRdmaBatch abandoned = borrowed.batch();
                    abandoned.set("lc4:pool_abandoned", "nope");
                    pool.release(borrowed);
                    ValkeyRdmaConnection next = pool.borrow();
                    try {
                        check("LC-4 next borrower PING clean", "PONG".equals(next.ping()));
                        check("LC-4 pool abandoned SET was never flushed", ctl.get("lc4:pool_abandoned") == null);

                        // Overlapping batches invalidate older batch
                        ValkeyRdmaBatch b1 = next.batch();
                        b1.ping();
                        ValkeyRdmaBatch b2 = next.batch();
                        b2.ping();
                        boolean staleThrew = false;
                        try {
                            b1.execute();
                        } catch (RdmaException expected) {
                            staleThrew = true;
                        }
                        check("LC-4 older batch invalidated on execute", staleThrew);
                        check("LC-4 newer batch executes cleanly", List.of("PONG").equals(b2.execute()));
                    } finally {
                        pool.release(next);
                    }
                }
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase4LifecycleAndBatches (LC-1, LC-4)");
    }

    private static void testPhase5Security() throws Exception {
        // SE-1 (codec): utf8Length and writeBulkString with unpaired surrogates never send leftover off-heap bytes.
        {
            String unpairedHigh = "\ud83d";
            String unpairedLow = "\udc00";
            String mixed = "a\ud83db";
            String validPair = "\ud83d\ude80"; // 🚀 (4 UTF-8 bytes)
            check("SE-1 utf8Length(unpairedHigh)==1", RdmaRespCodec.utf8Length(unpairedHigh) == 1);
            check("SE-1 utf8Length(unpairedLow)==1", RdmaRespCodec.utf8Length(unpairedLow) == 1);
            check("SE-1 utf8Length(mixed)==3", RdmaRespCodec.utf8Length(mixed) == 3);
            check("SE-1 utf8Length(validPair)==4", RdmaRespCodec.utf8Length(validPair) == 4);
            try (java.lang.foreign.Arena a = java.lang.foreign.Arena.ofConfined()) {
                java.lang.foreign.MemorySegment buf = a.allocate(128);
                // Poison buffer with a fake secret password first.
                byte[] secret = "SECRET_PASSWORD_9999999999999999".getBytes(StandardCharsets.US_ASCII);
                java.lang.foreign.MemorySegment.copy(secret, 0, buf, java.lang.foreign.ValueLayout.JAVA_BYTE, 0,
                        secret.length);
                long end = RdmaRespCodec.encodeStringCommand(buf, 0L, "SET", "k", unpairedHigh);
                int expectedLen = RdmaRespCodec.encodedStringCommandLength("SET", "k", unpairedHigh);
                check("SE-1 codec encoded length matches written bytes", end == expectedLen);
                byte[] wire = new byte[(int) end];
                java.lang.foreign.MemorySegment.copy(buf, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, wire, 0, (int) end);
                String wireStr = new String(wire, StandardCharsets.UTF_8);
                check("SE-1 codec wire is exact '$1\\r\\n?\\r\\n'",
                        "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n?\r\n".equals(wireStr));
            }
        }

        // SE-3: Reject integer overflow in encodedLength (cheap: 2048 refs to one 1 MiB array).
        {
            byte[] oneMb = new byte[1024 * 1024];
            byte[][] huge = new byte[2048][];
            java.util.Arrays.fill(huge, oneMb);
            boolean overflowThrew = false;
            try {
                RdmaRespCodec.encodedLength(huge);
            } catch (IllegalArgumentException expected) {
                overflowThrew = true;
            }
            check("SE-3 RdmaRespCodec.encodedLength rejects >2 GiB int overflow", overflowThrew);
        }

        // SE-2: Planted bogus libvalkey_rdma_ffm.so in CWD must be ignored by RdmaNative.
        if (RdmaNative.isNativeAvailable()) {
            Path tmpDir = Files.createTempDirectory("zettuce-se2-");
            try {
                Path planted = tmpDir.resolve("zettuce-c").resolve("build").resolve("libvalkey_rdma_ffm.so");
                Files.createDirectories(planted.getParent());
                Files.writeString(planted, "NOT_A_VALID_ELF_PLANTED_LIBRARY");
                String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
                String rawCp = System.getProperty("java.class.path");
                StringBuilder absCp = new StringBuilder();
                for (String entry : rawCp.split(java.io.File.pathSeparator)) {
                    if (!entry.isEmpty()) {
                        if (absCp.length() > 0) {
                            absCp.append(java.io.File.pathSeparatorChar);
                        }
                        absCp.append(Path.of(entry).toAbsolutePath());
                    }
                }
                ProcessBuilder pb = new ProcessBuilder(
                        javaBin,
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp", absCp.toString(),
                        "ai.intellistream.zettuce.ZettuceAccuracyTests",
                        "--se2-probe");
                pb.directory(tmpDir.toFile());
                pb.redirectErrorStream(true);
                Process child = pb.start();
                String out = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                int exit = child.waitFor();
                check("SE-2 subprocess ignored planted CWD library (exit=" + exit + ", out=" + out + ")",
                        exit == 0 && out.contains("SE2_NATIVE_OK=true"));
            } finally {
                // Clean up temp tree
                try (var walk = Files.walk(tmpDir)) {
                    walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (Exception ignored) {
                        }
                    });
                }
            }
        }

        // SE-1 (live connection + cluster), SE-4 (expiry validation), SE-6 (Sentinel auth)
        int[] portHolder = new int[1];
        Process fakeSrv = startFakeRespServer(portHolder);
        try {
            int port = portHolder[0];
            RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();

            try (ValkeyRdmaConnection c = ValkeyRdmaClient.create("127.0.0.1", port, opts).connect()) {
                // Poison argBuf with sensitive data before every unpaired-surrogate call.
                String poison = "TOP_SECRET_PASSWORD_1234567890_ABCDEF";
                c.set("se1:poison_key", poison);

                String s1 = "\ud83d";
                String s2 = "a\ud83db";
                String s3 = "\udc00";

                // set / get
                c.set("se1:k1", s1);
                check("SE-1 set/get unpaired high == '?'", "?".equals(c.get("se1:k1")));
                c.set("se1:poison_key", poison);
                c.set("se1:k2", s2);
                check("SE-1 set/get mixed == 'a?b'", "a?b".equals(c.get("se1:k2")));
                c.set("se1:poison_key", poison);
                c.set("se1:k3", s3);
                check("SE-1 set/get unpaired low == '?'", "?".equals(c.get("se1:k3")));

                // key containing unpaired surrogate (get + del)
                c.set("se1:poison_key", poison);
                c.set(s1, "v");
                check("SE-1 key unpaired surrogate maps to '?'", "v".equals(c.get("?")));
                check("SE-1 get with unpaired surrogate", "v".equals(c.get(s1)));
                c.set("se1:poison_key", poison);
                check("SE-1 del with unpaired surrogate", c.del(s1) == 1L);

                // hset / hget
                c.set("se1:poison_key", poison);
                c.hset("se1:h", s1, s2);
                check("SE-1 hset/hget unpaired surrogate", "a?b".equals(c.hget("se1:h", "?")));
                check("SE-1 hget with unpaired surrogate field", "a?b".equals(c.hget("se1:h", s1)));

                // execute
                c.set("se1:poison_key", poison);
                c.execute("SET", "se1:exec", s1);
                check("SE-1 execute unpaired surrogate == '?'", "?".equals(c.get("se1:exec")));

                // batch set/get/command
                c.set("se1:poison_key", poison);
                List<Object> brep = c.batch()
                        .set("se1:b1", s1)
                        .get("se1:b1")
                        .command("SET", "se1:b2", s2)
                        .get("se1:b2")
                        .execute();
                check("SE-1 batch set/get unpaired surrogate == '?'", "?".equals(brep.get(1)));
                check("SE-1 batch command unpaired surrogate == 'a?b'", "a?b".equals(brep.get(3)));

                // SE-4: Reject 0, negative, and overflowing expiries without storing the key.
                for (long badSec : new long[] { 0L, -1L, Long.MIN_VALUE, Long.MAX_VALUE / 2L }) {
                    boolean threw = false;
                    try {
                        c.setEx("se4:bad_ex", badSec, "nope");
                    } catch (IllegalArgumentException expected) {
                        threw = true;
                    }
                    check("SE-4 setEx(" + badSec + ") threw IllegalArgumentException", threw);
                }
                for (long badMs : new long[] { 0L, -1L, Long.MIN_VALUE }) {
                    boolean threw = false;
                    try {
                        c.setPx("se4:bad_px", badMs, "nope");
                    } catch (IllegalArgumentException expected) {
                        threw = true;
                    }
                    check("SE-4 setPx(" + badMs + ") threw IllegalArgumentException", threw);
                }
                check("SE-4 bad setEx did not store key", c.get("se4:bad_ex") == null);
                check("SE-4 bad setPx did not store key", c.get("se4:bad_px") == null);
                // SE-4 positive expiry still works
                check("SE-4 positive setPx succeeds", "OK".equals(c.setPx("se4:good", 60_000L, "ok")));
                check("SE-4 positive setPx has TTL > 0", c.ttl("se4:good") > 0L);

                // SE-3: Oversized multi-arg command (> 512 MiB) rejected before off-heap overflow.
                if (RdmaNative.isNativeAvailable()) {
                    byte[] oneMb = new byte[1024 * 1024];
                    byte[][] over512 = new byte[514][];
                    over512[0] = "MSET".getBytes(StandardCharsets.US_ASCII);
                    for (int i = 1; i < over512.length; i++) {
                        over512[i] = oneMb;
                    }
                    boolean capThrew = false;
                    try {
                        c.executeRaw(over512);
                    } catch (IllegalArgumentException expected) {
                        capThrew = true;
                    }
                    check("SE-3 connection executeRaw rejects >512 MiB", capThrew);
                    check("SE-3 connection remains usable after rejected oversized command", "PONG".equals(c.ping()));
                }
            }

            if (RdmaNative.isNativeAvailable()) {
                // SE-6: Embedded NUL bytes in Java credentials/seeds/sentinel throw IllegalArgumentException (never silent drop).
                RdmaConnectionOptions nulPassOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .auth("alice", "\0secret")
                        .build();
                boolean connNulThrew = false;
                try (ValkeyRdmaConnection ignored = ValkeyRdmaClient.create("127.0.0.1", port, nulPassOpts).connect()) {
                } catch (IllegalArgumentException expected) {
                    connNulThrew = true;
                }
                check("SE-6 connection rejects NUL in password", connNulThrew);

                boolean clusterNulThrew = false;
                try (ValkeyRdmaClusterClient ignored = ValkeyRdmaClusterClient.connect("127.0.0.1", port, nulPassOpts)) {
                } catch (IllegalArgumentException expected) {
                    clusterNulThrew = true;
                }
                check("SE-6 cluster rejects NUL in password", clusterNulThrew);

                boolean sentNulThrew = false;
                try {
                    ValkeyRdmaSentinel.resolveMaster("127.0.0.1", port, "mymaster", Duration.ofSeconds(1),
                            RdmaConnectionOptions.Transport.TCP, "alice", "\0secret");
                } catch (IllegalArgumentException expected) {
                    sentNulThrew = true;
                }
                check("SE-6 sentinel rejects NUL in password", sentNulThrew);

                // SE-1 & SE-4 on ClusterClient
                try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, opts)) {
                    cl.set("se1:c", "\ud83d");
                    check("SE-1 cluster set/get unpaired surrogate == '?'", "?".equals(cl.get("se1:c")));
                    boolean negThrew = false;
                    try {
                        cl.set("se4:cbad", "nope", -10L, RdmaEngineNative.SET_FLAG_NONE);
                    } catch (IllegalArgumentException expected) {
                        negThrew = true;
                    }
                    check("SE-4 cluster set(pxMs=-10) threw IllegalArgumentException", negThrew);
                    check("SE-4 cluster bad set did not store key", cl.get("se4:cbad") == null);
                }

                // SE-6: Authenticated Sentinel lookup & connectMaster
                int[] sentPortHolder = new int[1];
                Process sentSrv = startFakeRespServer(sentPortHolder);
                try {
                    int sentPort = sentPortHolder[0];
                    try (ValkeyRdmaConnection sctl = ValkeyRdmaClient.create("127.0.0.1", sentPort, opts).connect()) {
                        sctl.execute("FAKE", "SET_SENTINEL_MASTER", "mymaster", "127.0.0.1", String.valueOf(port));
                        sctl.execute("FAKE", "REQUIRE_AUTH", "suser", "spass");
                    }
                    boolean unauthFailed = false;
                    try {
                        ValkeyRdmaSentinel.resolveMaster("127.0.0.1", sentPort, "mymaster", Duration.ofSeconds(2),
                                RdmaConnectionOptions.Transport.TCP, null, null);
                    } catch (RdmaException expected) {
                        unauthFailed = true;
                    }
                    check("SE-6 unauthenticated sentinel resolveMaster failed", unauthFailed);

                    ValkeyRdmaSentinel.HostPort hp = ValkeyRdmaSentinel.resolveMaster("127.0.0.1", sentPort, "mymaster",
                            Duration.ofSeconds(2), RdmaConnectionOptions.Transport.TCP, "suser", "spass");
                    check("SE-6 authenticated sentinel resolved master", "127.0.0.1".equals(hp.host()) && hp.port() == port);

                    try (ValkeyRdmaConnection mc = ValkeyRdmaSentinel.connectMaster(
                            List.of(new ValkeyRdmaSentinel.HostPort("127.0.0.1", sentPort)),
                            "mymaster", opts, "suser", "spass")) {
                        check("SE-6 connectMaster with sentinel auth PING==PONG", "PONG".equals(mc.ping()));
                    }
                } finally {
                    stopServer(sentSrv);
                }
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase5Security (SE-1, SE-2, SE-3, SE-4, SE-6)");
    }

    private static void testPhase6Pools() throws Exception {
        int[] portHolder = new int[1];
        Process fakeSrv = startFakeRespServer(portHolder);
        try {
            int port = portHolder[0];
            RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();
            ValkeyRdmaClient client = ValkeyRdmaClient.create("127.0.0.1", port, opts);

            // PL-1 (D3): Pool closes and replaces any connection whose session state changed
            // (SELECT, WATCH, MULTI, AUTH, SUBSCRIBE, CLIENT SETNAME), while reusing clean ones.
            try (ValkeyRdmaPool pool = new ValkeyRdmaPool(client, 1, 1, Duration.ofSeconds(2), Duration.ofSeconds(60))) {
                // Clean reuse check (same CLIENT ID)
                long cleanId1;
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    cleanId1 = ((Number) c.execute("CLIENT", "ID")).longValue();
                }
                long cleanId2;
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    cleanId2 = ((Number) c.execute("CLIENT", "ID")).longValue();
                }
                check("PL-1 clean connection reused by pool", cleanId1 == cleanId2);

                // Cleanly completed MULTI..SET..EXEC without session mutations must ALSO reuse the same connection!
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.multi();
                    c.set("pl1:clean_tx", "v");
                    c.exec();
                }
                long cleanId3;
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    cleanId3 = ((Number) c.execute("CLIENT", "ID")).longValue();
                }
                check("PL-1 cleanly completed MULTI..EXEC reused same connection", cleanId2 == cleanId3);

                // 1. SELECT db mutation
                long beforeId = cleanId3;
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.select(2);
                    c.set("pl1:db2_only", "secret_in_db2");
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 SELECT evicted dirty connection", afterId != beforeId);
                    check("PL-1 next borrower is back on DB 0", c.get("pl1:db2_only") == null);
                    beforeId = afterId;
                }

                // 2. WATCH mutation
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.execute("WATCH", "pl1:watched");
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 WATCH evicted dirty connection", afterId != beforeId);
                    check("PL-1 next borrower hasWatch==false", !c.hasWatch());
                    beforeId = afterId;
                }

                // 3. MULTI mutation (including batched MULTI)
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.batch().command("MULTI").set("pl1:in_tx", "1").execute();
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 batched MULTI evicted dirty connection", afterId != beforeId);
                    check("PL-1 next borrower PING==PONG (not QUEUED)", "PONG".equals(c.ping()));
                    beforeId = afterId;
                }

                // 4. AUTH mutation
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.auth("otherpass");
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 AUTH evicted dirty connection", afterId != beforeId);
                    beforeId = afterId;
                }

                // 5. SUBSCRIBE mutation
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.execute("SUBSCRIBE", "pl1:chan");
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 SUBSCRIBE evicted dirty connection", afterId != beforeId);
                    check("PL-1 next borrower PING==PONG after SUBSCRIBE eviction", "PONG".equals(c.ping()));
                    beforeId = afterId;
                }

                // 6. CLIENT SETNAME mutation
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    c.execute("CLIENT", "SETNAME", "dirty-borrower");
                }
                try (ValkeyRdmaConnection c = pool.borrow()) {
                    long afterId = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 CLIENT SETNAME evicted dirty connection", afterId != beforeId);
                    check("PL-1 next borrower has clean client name", c.execute("CLIENT", "GETNAME") == null);
                }
            }

            // PL-1 baseline check: a pool configured with database=1 & clientName reuses clean connections!
            RdmaConnectionOptions db1Opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .database(1)
                    .clientName("pool-base")
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();
            try (ValkeyRdmaPool db1Pool = new ValkeyRdmaPool(
                    ValkeyRdmaClient.create("127.0.0.1", port, db1Opts), 1, 1, Duration.ofSeconds(2), Duration.ofSeconds(60))) {
                long id1;
                try (ValkeyRdmaConnection c = db1Pool.borrow()) {
                    id1 = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 configured clientName active", "pool-base".equals(c.execute("CLIENT", "GETNAME")));
                }
                try (ValkeyRdmaConnection c = db1Pool.borrow()) {
                    long id2 = ((Number) c.execute("CLIENT", "ID")).longValue();
                    check("PL-1 configured baseline connection reused without false eviction", id1 == id2);
                }
            }

            // PL-2: try-with-resources borrow, double-release safety, use-after-release, and release/close race.
            try (ValkeyRdmaPool pool = new ValkeyRdmaPool(client, 1, 1, Duration.ofMillis(150), Duration.ofSeconds(60))) {
                // 10 consecutive try (var c = pool.borrow()) never leak permits on maxTotal=1 pool.
                for (int i = 0; i < 10; i++) {
                    try (ValkeyRdmaConnection c = pool.borrow()) {
                        check("PL-2 try-with-resources PING #" + i, "PONG".equals(c.ping()));
                    }
                }
                // Double release + try-with-resources release must NOT inflate permits or return same connection twice.
                ValkeyRdmaConnection lease1 = pool.borrow();
                pool.release(lease1);
                pool.release(lease1); // second release must be a no-op
                lease1.close();       // close after release must be a no-op
                boolean useAfterReleaseThrew = false;
                try {
                    lease1.ping();
                } catch (RdmaException expected) {
                    useAfterReleaseThrew = true;
                }
                check("PL-2 use-after-release threw RdmaException", useAfterReleaseThrew);

                // Borrow once -> a second concurrent borrow must time out (proving permits stayed at 1!).
                try (ValkeyRdmaConnection held = pool.borrow()) {
                    boolean secondTimedOut = false;
                    try (ValkeyRdmaConnection second = pool.borrow()) {
                        second.ping();
                    } catch (RdmaException expected) {
                        secondTimedOut = true;
                    }
                    check("PL-2 double release did not inflate permits above maxTotal=1", secondTimedOut);
                    // Also check try-with-resources + explicit release inside try does not hurt subsequent borrowers
                    pool.release(held);
                }
                try (ValkeyRdmaConnection after = pool.borrow()) {
                    check("PL-2 pool healthy after explicit release inside try-with-resources", "PONG".equals(after.ping()));
                }

                // Releasing a foreign (unpooled) connection must throw IllegalArgumentException.
                try (ValkeyRdmaConnection foreign = client.connect()) {
                    boolean foreignThrew = false;
                    try {
                        pool.release(foreign);
                    } catch (IllegalArgumentException expected) {
                        foreignThrew = true;
                    }
                    check("PL-2 releasing foreign connection threw IllegalArgumentException", foreignThrew);
                }
            }

            // PL-2: release() racing close() must never leave connections stranded in idle.
            for (int iter = 0; iter < 30; iter++) {
                ValkeyRdmaPool racePool = new ValkeyRdmaPool(client, 2, 2, Duration.ofSeconds(2), Duration.ofSeconds(60));
                ValkeyRdmaConnection c1 = racePool.borrow();
                ValkeyRdmaConnection c2 = racePool.borrow();
                Thread tRel = new Thread(() -> {
                    racePool.release(c1);
                    racePool.release(c2);
                });
                Thread tClose = new Thread(racePool::close);
                tRel.start();
                tClose.start();
                tRel.join();
                tClose.join();
                check("PL-2 release/close race left 0 idle connections (iter=" + iter + ")",
                        racePool.metrics().idle() == 0);
            }

            // PL-4: Failed connect frees off-heap Arena (verify VmRSS does not grow by ~75 KiB/failure).
            int deadPort;
            try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
                deadPort = ss.getLocalPort();
            }
            RdmaConnectionOptions fastFailOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .connectTimeout(Duration.ofMillis(200))
                    .ioTimeout(Duration.ofMillis(200))
                    .build();
            ValkeyRdmaClient deadClient = ValkeyRdmaClient.create("127.0.0.1", deadPort, fastFailOpts);
            long rssBeforeKb = readVmRssKb();
            int failed = 0;
            for (int i = 0; i < 600; i++) {
                try (ValkeyRdmaConnection ignored = deadClient.connect()) {
                    throw new AssertionError("Expected connect failure on closed port " + deadPort);
                } catch (RdmaException expected) {
                    failed++;
                }
            }
            long rssAfterKb = readVmRssKb();
            check("PL-4 600 failed connects threw cleanly", failed == 600);
            if (rssBeforeKb > 0 && rssAfterKb > 0) {
                // 600 * 75 KiB = ~45 MiB if scratchArena leaked; with arena.close() growth stays well under 25 MiB.
                check("PL-4 VmRSS growth bounded (before=" + rssBeforeKb + "kB, after=" + rssAfterKb + "kB)",
                        (rssAfterKb - rssBeforeKb) < 25_000L);
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase6Pools (PL-1, PL-2, PL-4)");
    }

    private static void testPhase7ClientBugs() throws Exception {
        int[] portBox = new int[1];
        Process fakeSrv = startFakeRespServer(portBox);
        int port = portBox[0];
        try {
            // CB-1 & CB-2: Native Pub/Sub pre-ack message buffering + zero-timeout poll
            if (Zettuce.isNativeAvailable()) {
                RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();
                try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                    ctl.execute("FAKE", "PUBSUB_MSG_BEFORE_ACK", "jcb1:ch", "j-pre-ack");
                }
                try (ValkeyRdmaPubSub ps = ValkeyRdmaPubSub.connect("127.0.0.1", port, tcpOpts)) {
                    ps.subscribe("jcb1:ch");
                    ValkeyRdmaPubSub.PubSubMessage msg = ps.poll(0);
                    check("CB-1 Java poll(0) returned buffered pre-ack message",
                            msg != null && msg.kind() == RdmaEngineNative.PUBSUB_MESSAGE
                                    && "jcb1:ch".equals(msg.channel()) && "j-pre-ack".equals(msg.payload()));
                    long t0 = System.nanoTime();
                    ValkeyRdmaPubSub.PubSubMessage empty = ps.poll(0);
                    long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                    check("CB-2 Java empty poll(0) returned null", empty == null);
                    check("CB-2 Java poll(0) returned promptly (" + elapsedMs + "ms)", elapsedMs < 200);
                }

                // Run shared contract test on native C engine first
                runPhase7BackendContractTest(port, false);
            }

            // Always run identical contract test on pure-Java fallback (CB-3, CB-4, CB-6)
            runPhase7BackendContractTest(port, true);
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase7ClientBugs (CB-1, CB-2, CB-3, CB-4, CB-6 native + Java fallback)");
    }

    private static void testPhase8Performance() throws Exception {
        int[] portBox = new int[1];
        Process fakeSrv = startFakeRespServer(portBox);
        int port = portBox[0];
        try {
            RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();

            // PF-5: pool.async() uses bounded platform threads by default, so saturating slow native FFM
            // calls never pins virtual-thread carriers or starves unrelated virtual threads.
            int concurrency = Math.max(Runtime.getRuntime().availableProcessors() * 2, 16);
            try (ValkeyRdmaPool pool = Zettuce.pool("127.0.0.1", port, concurrency, tcpOpts)) {
                ValkeyRdmaAsyncCommands async = pool.async();
                async.set("pf5:k", "pf5-val").get(5, TimeUnit.SECONDS);

                // Verify worker thread is a platform daemon thread (never virtual).
                Boolean isVirtualWorker = async.withConnection(c -> Thread.currentThread().isVirtual())
                        .get(5, TimeUnit.SECONDS);
                String workerName = async.withConnection(c -> Thread.currentThread().getName())
                        .get(5, TimeUnit.SECONDS);
                check("PF-5 default async worker is NOT a virtual thread", Boolean.FALSE.equals(isVirtualWorker));
                check("PF-5 default async worker name prefix", workerName.startsWith("zettuce-pool-async-"));

                try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                    ctl.execute("FAKE", "DELAY_REPLY", "350", "GET", Integer.toString(concurrency));
                }
                List<CompletableFuture<String>> slowFuts = new ArrayList<>(concurrency);
                for (int i = 0; i < concurrency; i++) {
                    slowFuts.add(async.get("pf5:k"));
                }
                Thread.sleep(40);

                // Schedule an unrelated virtual thread while all native pool calls are blocked in C.
                long vtStart = System.nanoTime();
                CompletableFuture<Long> vtDone = new CompletableFuture<>();
                Thread.startVirtualThread(() -> vtDone.complete((System.nanoTime() - vtStart) / 1_000_000L));
                long vtLatencyMs = vtDone.get(2, TimeUnit.SECONDS);
                check("PF-5 unrelated virtual thread not starved (" + vtLatencyMs + "ms)", vtLatencyMs < 150);

                for (CompletableFuture<String> f : slowFuts) {
                    check("PF-5 slow async GET value", "pf5-val".equals(f.get(5, TimeUnit.SECONDS)));
                }
            }

            // PF-5 backpressure: queued async tasks count queue wait against borrowTimeout and increment timeoutsTotal.
            ValkeyRdmaClient bpClient = ValkeyRdmaClient.create("127.0.0.1", port, tcpOpts);
            try (ValkeyRdmaPool bpPool = new ValkeyRdmaPool(bpClient, 1, 1, Duration.ofMillis(120), Duration.ofSeconds(60))) {
                ValkeyRdmaAsyncCommands bpAsync = bpPool.async();
                bpAsync.set("pf5:bp", "ok").get(5, TimeUnit.SECONDS);
                try (ValkeyRdmaConnection ctl = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                    ctl.execute("FAKE", "DELAY_REPLY", "400", "GET", "1");
                }
                CompletableFuture<String> f1 = bpAsync.get("pf5:bp");
                Thread.sleep(20);
                CompletableFuture<String> f2 = bpAsync.get("pf5:bp");
                check("PF-5 first slow GET succeeded", "ok".equals(f1.get(5, TimeUnit.SECONDS)));
                boolean timedOut = false;
                try {
                    f2.get(5, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException expected) {
                    timedOut = expected.getCause() instanceof RdmaException
                            && expected.getCause().getMessage().contains("borrow timeout");
                }
                check("PF-5 queued async GET honored borrowTimeout", timedOut);
                check("PF-5 timeoutsTotal incremented", bpPool.metrics().timeoutsTotal() >= 1);
            }

            // PF-7: Short ASCII (<=64B), large ASCII (>64B bulk copy), and mixed UTF-8 (<=64B and >64B) fidelity.
            try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                int[] sizes = new int[] { 0, 1, 16, 63, 64, 65, 256, 4096, 131072 };
                for (int sz : sizes) {
                    String val = "A".repeat(sz);
                    String key = "pf7:ascii:" + sz;
                    check("PF-7 set ascii len=" + sz, "OK".equals(c.set(key, val)));
                    check("PF-7 get ascii len=" + sz, val.equals(c.get(key)));
                }
                String shortUtf8 = "hi-é-🚀";
                String longUtf8 = "prefix-".repeat(20) + "日本語-🚀-end";
                check("PF-7 set short UTF-8", "OK".equals(c.set("pf7:u8s", shortUtf8)));
                check("PF-7 get short UTF-8", shortUtf8.equals(c.get("pf7:u8s")));
                check("PF-7 set long UTF-8", "OK".equals(c.set("pf7:u8l", longUtf8)));
                check("PF-7 get long UTF-8", longUtf8.equals(c.get("pf7:u8l")));
            }
        } finally {
            stopServer(fakeSrv);
        }
        System.out.println("  [PASS] testPhase8Performance (PF-3, PF-5 platform-thread async, PF-7 ASCII bulk copy)");
    }

    private static void runPhase7BackendContractTest(int port, boolean forceJavaFallback) throws Exception {
        String tag = forceJavaFallback ? "java-fallback" : "native";
        String prev = System.getProperty("zettuce.force.java.fallback");
        if (forceJavaFallback) {
            System.setProperty("zettuce.force.java.fallback", "true");
        } else {
            System.clearProperty("zettuce.force.java.fallback");
        }
        try {
            RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(2))
                    .build();

            // CB-3 & CB-4: WRONGTYPE throws ValkeyCommandException on typed commands,
            // and returns ValkeyCommandException entries in batch & MULTI/EXEC without aborting sibling replies.
            try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                String listKey = "cb3:" + tag + ":list";
                c.del(listKey);
                c.execute("LPUSH", listKey, "v1");

                boolean getWrongType = false;
                try {
                    c.get(listKey);
                } catch (ValkeyCommandException expected) {
                    getWrongType = expected.getMessage().contains("WRONGTYPE");
                }
                check("CB-3 [" + tag + "] get(list) throws ValkeyCommandException", getWrongType);

                boolean incrWrongType = false;
                try {
                    c.incrBy(listKey, 1);
                } catch (ValkeyCommandException expected) {
                    incrWrongType = expected.getMessage().contains("WRONGTYPE");
                }
                check("CB-3 [" + tag + "] incrBy(list) throws ValkeyCommandException", incrWrongType);

                boolean hgetWrongType = false;
                try {
                    c.hget(listKey, "f");
                } catch (ValkeyCommandException expected) {
                    hgetWrongType = expected.getMessage().contains("WRONGTYPE");
                }
                check("CB-3 [" + tag + "] hget(list) throws ValkeyCommandException", hgetWrongType);
                check("CB-3 [" + tag + "] connection remains healthy after WRONGTYPE", "PONG".equals(c.ping()));

                // CB-4: Batch with embedded WRONGTYPE preserves all sibling replies
                ValkeyRdmaBatch b = c.batch();
                b.set("cb4:" + tag + ":k1", "val1")
                        .command("INCR", listKey)
                        .get("cb4:" + tag + ":k1");
                List<Object> batchRes = b.execute();
                check("CB-4 [" + tag + "] batch returned all 3 replies", batchRes.size() == 3);
                check("CB-4 [" + tag + "] batch[0] == OK", "OK".equals(batchRes.get(0)));
                check("CB-4 [" + tag + "] batch[1] is ValkeyCommandException",
                        batchRes.get(1) instanceof ValkeyCommandException ex
                                && ex.getMessage().contains("WRONGTYPE"));
                check("CB-4 [" + tag + "] batch[2] == val1", "val1".equals(batchRes.get(2)));

                // CB-4: MULTI/EXEC with embedded WRONGTYPE preserves all sibling replies
                c.multi();
                c.execute("SET", "cb4:" + tag + ":txk", "txv");
                c.execute("INCR", listKey);
                c.execute("GET", "cb4:" + tag + ":txk");
                List<Object> execRes = c.exec();
                check("CB-4 [" + tag + "] EXEC returned all 3 replies", execRes.size() == 3);
                check("CB-4 [" + tag + "] EXEC[0] == OK", "OK".equals(execRes.get(0)));
                check("CB-4 [" + tag + "] EXEC[1] is ValkeyCommandException",
                        execRes.get(1) instanceof ValkeyCommandException ex
                                && ex.getMessage().contains("WRONGTYPE"));
                check("CB-4 [" + tag + "] EXEC[2] == txv", "txv".equals(execRes.get(2)));

                // CB-6 (1): Dynamic SELECT DB is remembered across reconnect, while DISCARDed
                // or WATCH-aborted MULTI SELECTs must NOT leak into reconnect replay.
                c.set("cb6:" + tag + ":db0key", "in-db-0");

                c.multi();
                c.execute("SELECT", "5");
                c.discard();
                c.reconnect();
                check("CB-6 [" + tag + "] DISCARDed MULTI SELECT 5 did not pollute reconnect DB",
                        "in-db-0".equals(c.get("cb6:" + tag + ":db0key")));

                c.execute("WATCH", "cb6:" + tag + ":db0key");
                try (ValkeyRdmaConnection other = Zettuce.connect("127.0.0.1", port, tcpOpts)) {
                    other.set("cb6:" + tag + ":db0key", "modified-by-other");
                }
                c.multi();
                c.execute("SELECT", "5");
                List<Object> abortedExec = c.exec();
                check("CB-6 [" + tag + "] WATCH-aborted EXEC returned null", abortedExec == null);
                c.reconnect();
                check("CB-6 [" + tag + "] WATCH-aborted MULTI SELECT 5 did not pollute reconnect DB",
                        "modified-by-other".equals(c.get("cb6:" + tag + ":db0key")));

                c.multi();
                c.execute("SELECT", "2");
                List<Object> committedSel = c.exec();
                check("CB-6 [" + tag + "] committed MULTI SELECT 2 succeeded",
                        committedSel != null && committedSel.size() == 1 && "OK".equals(committedSel.get(0)));
                c.set("cb6:" + tag + ":db2key", "in-db-2");
                c.reconnect();
                check("CB-6 [" + tag + "] committed MULTI SELECT 2 replayed after reconnect",
                        "in-db-2".equals(c.get("cb6:" + tag + ":db2key")));

                c.execute("HELLO", "3", "SETNAME", "cb6-hello-" + tag);
                c.reconnect();
                check("CB-6 [" + tag + "] HELLO SETNAME replayed after reconnect",
                        ("cb6-hello-" + tag).equals(c.execute("CLIENT", "GETNAME")));
            }

            if (!forceJavaFallback) {
                try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, tcpOpts)) {
                    boolean clGetErr = false;
                    try {
                        cl.get("cb3:native:list");
                    } catch (ValkeyCommandException expected) {
                        clGetErr = expected.getMessage().contains("WRONGTYPE");
                    }
                    check("CB-3 [cluster] get(list) throws ValkeyCommandException", clGetErr);

                    boolean clIncrErr = false;
                    try {
                        cl.incrBy("cb3:native:list", 1);
                    } catch (ValkeyCommandException expected) {
                        clIncrErr = expected.getMessage().contains("WRONGTYPE");
                    }
                    check("CB-3 [cluster] incrBy(list) throws ValkeyCommandException", clIncrErr);
                }
            }

            // CB-6 (2): Hostile RESP replies (huge array, huge bulk, bad int, deep nesting) never OOM
            // or leak raw NumberFormatException and always close the connection.
            StringBuilder deepNested = new StringBuilder();
            for (int d = 0; d < 72; d++) {
                deepNested.append("*1\r\n");
            }
            deepNested.append("+leaf\r\n");
            String[][] hostileCases = new String[][] {
                    // Truncated headers need server CLOSE so we verify no OOM without waiting ioTimeout;
                    // syntax/depth errors keep the socket open so !c.isOpen() proves client-side close.
                    { "*2000000000\r\n", "CLOSE" },
                    { "$536870912\r\n", "CLOSE" },
                    { ":notanint\r\n", "" },
                    { deepNested.toString(), "" }
            };
            RdmaConnectionOptions noRetryOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(1))
                    .build();
            for (int i = 0; i < hostileCases.length; i++) {
                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", port, noRetryOpts)) {
                    c.setAutoReconnect(false);
                    if (hostileCases[i][1].isEmpty()) {
                        c.execute("FAKE", "RAW_REPLY", hostileCases[i][0], "PING");
                    } else {
                        c.execute("FAKE", "RAW_REPLY", hostileCases[i][0], "PING", hostileCases[i][1]);
                    }
                    boolean gotRdmaEx = false;
                    try {
                        c.ping();
                    } catch (ValkeyCommandException unexpected) {
                        throw new AssertionError("Hostile reply #" + i + " should throw RdmaException, not ValkeyCommandException", unexpected);
                    } catch (RdmaException expected) {
                        gotRdmaEx = true;
                    }
                    check("CB-6 [" + tag + "] hostile payload #" + i + " threw RdmaException", gotRdmaEx);
                    check("CB-6 [" + tag + "] hostile payload #" + i + " closed connection", !c.isOpen());
                }
            }

            // CB-6 (3): AF_UNIX socket honors ioTimeout instead of hanging forever
            Path sockPath = Files.createTempDirectory("zettuce-cb6-uds").resolve("silent.sock");
            java.net.UnixDomainSocketAddress udsAddr = java.net.UnixDomainSocketAddress.of(sockPath);
            try (java.nio.channels.ServerSocketChannel ssc =
                    java.nio.channels.ServerSocketChannel.open(java.net.StandardProtocolFamily.UNIX)) {
                ssc.bind(udsAddr);
                List<java.nio.channels.SocketChannel> accepted = Collections.synchronizedList(new ArrayList<>());
                Thread acceptor = new Thread(() -> {
                    try {
                        accepted.add(ssc.accept());
                    } catch (Exception ignored) {
                    }
                });
                acceptor.setDaemon(true);
                acceptor.start();

                RdmaConnectionOptions udsOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.UNIX)
                        .ioTimeout(Duration.ofMillis(200))
                        .connectTimeout(Duration.ofSeconds(1))
                        .build();
                try (ValkeyRdmaConnection uds = Zettuce.connect(sockPath.toString(), 0, udsOpts)) {
                    uds.setAutoReconnect(false);
                    long t0 = System.nanoTime();
                    boolean timedOut = false;
                    try {
                        uds.ping();
                    } catch (RdmaException expected) {
                        timedOut = true;
                    }
                    long dtMs = (System.nanoTime() - t0) / 1_000_000L;
                    check("CB-6 [" + tag + "] AF_UNIX silent peer timed out with RdmaException", timedOut);
                    check("CB-6 [" + tag + "] AF_UNIX timeout bounded (" + dtMs + "ms)", dtMs >= 100 && dtMs < 1500);
                } finally {
                    for (java.nio.channels.SocketChannel ch : accepted) {
                        try {
                            ch.close();
                        } catch (Exception ignored) {
                        }
                    }
                }
            } finally {
                Files.deleteIfExists(sockPath);
                Files.deleteIfExists(sockPath.getParent());
            }
        } finally {
            if (prev == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prev);
            }
        }
    }

    private static long readVmRssKb() {
        try {
            Path status = Path.of("/proc/self/status");
            if (!Files.isReadable(status)) {
                return -1L;
            }
            for (String line : Files.readAllLines(status)) {
                if (line.startsWith("VmRSS:")) {
                    String[] parts = line.trim().split("\\s+");
                    if (parts.length >= 2) {
                        return Long.parseLong(parts[1]);
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return -1L;
    }

    private static void testBinaryEmptyVsNullAndUtf8(String host, int port) {
        try (ValkeyRdmaConnection c = Zettuce.connectLowLatency(host, port)) {
            check("SET empty", "OK".equals(c.set("jz:empty", "")));
            check("GET empty == ''", "".equals(c.get("jz:empty")));
            check("GET missing == null", c.get("jz:no_such_key") == null);

            String utf8 = "zettuce-🚀-日本語-Ελληνικά-éàü";
            check("SET utf8", "OK".equals(c.set("jz:utf8", utf8)));
            check("GET utf8 exact", utf8.equals(c.get("jz:utf8")));

            byte[] binKey = new byte[] { 'b', 0, '\r', '\n', '$', '1', (byte) 0xFF };
            byte[] binVal = new byte[512];
            for (int i = 0; i < binVal.length; i++) {
                binVal[i] = (byte) (i & 0xFF);
            }
            byte[] poison = "\r\n-ERR fake\r\n$-1\r\n+PONG\r\n".getBytes(StandardCharsets.US_ASCII);
            System.arraycopy(poison, 0, binVal, 16, poison.length);
            check("setBytes binary", "OK".equals(c.setBytes(binKey, binVal)));
            check("getBytes binary exact", Arrays.equals(binVal, c.getBytes(binKey)));
        }
        System.out.println("  [PASS] testBinaryEmptyVsNullAndUtf8");
    }

    private static void testFragmentedRxAnd16KbWrapAround(String host, int port) {
        RdmaConnectionOptions tinyRx = RdmaConnectionOptions.builder()
                .rxBufferSize(16 * 1024)
                .busyPoll(false)
                .spinMicros(20)
                .ioTimeout(Duration.ofSeconds(5))
                .build();
        try (ValkeyRdmaConnection c = Zettuce.connect(host, port, tinyRx)) {
            // 1. Exact RX MR wrap boundaries without fragmentation
            int[] sizes = { 0, 1, 7, 255, 256, 257, 4096, 16375, 16382, 16383, 16384, 16385, 45000 };
            for (int sz : sizes) {
                String payload = "Z".repeat(sz);
                check("SET sz=" + sz, "OK".equals(c.set("jz:bnd", payload)));
                check("GET sz=" + sz, payload.equals(c.get("jz:bnd")));
            }
            // 2. 1-byte fragmented replies splitting every CRLF & bulk header
            c.execute("NEMESIS", "FRAGMENT", "1");
            for (int i = 0; i < 20; i++) {
                String v = "java-frag1-" + i + "-payload";
                check("frag1 SET", "OK".equals(c.set("jz:f1", v)));
                check("frag1 GET", v.equals(c.get("jz:f1")));
            }
            // 3. 3-byte fragmented replies with C-side batch
            c.execute("NEMESIS", "FRAGMENT", "3");
            List<Object> batch = c.batch().ping().set("jz:fb", "ok3").get("jz:fb").execute();
            check("frag3 batch", List.of("PONG", "OK", "ok3").equals(batch));
            c.execute("NEMESIS", "FRAGMENT", "0");
        }
        System.out.println("  [PASS] testFragmentedRxAnd16KbWrapAround (1B/3B frag + 16 KiB RX wraps)");
    }

    private static void testAbruptQpDropAutoReconnect(String host, int port) {
        try (ValkeyRdmaConnection c = Zettuce.connect(host, port)) {
            check("pre-drop PING", "PONG".equals(c.ping()));
            c.execute("NEMESIS", "DROP_NEXT", "1");
            // Server severs QP mid-flight WITHOUT reply; autoReconnect transparently recovers!
            check("post-abrupt-drop PING auto-reconnected", "PONG".equals(c.ping()));
            check("post-abrupt-drop SET", "OK".equals(c.set("jz:drop", "survived")));
            check("post-abrupt-drop GET", "survived".equals(c.get("jz:drop")));
        }
        System.out.println("  [PASS] testAbruptQpDropAutoReconnect");
    }

    private static void testConcurrentPoolAtomicIncrUnderDropAll(String host, int port) throws Exception {
        try (ValkeyRdmaConnection setup = Zettuce.connect(host, port)) {
            setup.del("jz:pool:cnt");
        }
        int threads = 4;
        int perThread = 60;
        Set<Long> seen = Collections.synchronizedSet(new HashSet<>());
        try (ValkeyRdmaPool pool = Zettuce.pool(host, port, threads);
                ExecutorService ex = Executors.newFixedThreadPool(threads)) {
            List<Callable<Integer>> tasks = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                tasks.add(() -> {
                    int indeterminate = 0;
                    for (int i = 0; i < perThread; i++) {
                        try {
                            long v = pool.execute(c -> c.incr("jz:pool:cnt"));
                            if (!seen.add(v)) {
                                throw new AssertionError("Duplicate atomic INCR value: " + v);
                            }
                        } catch (RdmaException e) {
                            indeterminate++;
                        }
                    }
                    return indeterminate;
                });
            }
            List<Future<Integer>> futs = new java.util.ArrayList<>();
            for (Callable<Integer> task : tasks) {
                futs.add(ex.submit(task));
            }
            // Inject 2 DROP_ALL storms mid-flight
            try (ValkeyRdmaConnection nem = Zettuce.connect(host, port)) {
                Thread.sleep(15);
                nem.execute("NEMESIS", "DROP_ALL");
                Thread.sleep(15);
                nem.execute("NEMESIS", "DROP_ALL");
            }
            int infoTotal = 0;
            for (Future<Integer> f : futs) {
                infoTotal += f.get(10, TimeUnit.SECONDS);
            }
            try (ValkeyRdmaConnection chk = Zettuce.connect(host, port)) {
                long finalVal = Long.parseLong(chk.get("jz:pool:cnt"));
                check("counter conservation", seen.size() <= finalVal && finalVal <= seen.size() + infoTotal);
            }
        }
        System.out.println("  [PASS] testConcurrentPoolAtomicIncrUnderDropAll (" + seen.size() + " unique INCRs)");
    }

    private static void testPhase1TlsAndCredentialRotation() throws Exception {
        check("TLS available in Java", ValkeyRdmaClient.isTlsAvailable());
        String redactedStr = Credentials.of("audit-user", "super-secret-token").toString();
        check("Credentials.toString redacts secret",
                redactedStr.contains("[REDACTED]") && !redactedStr.contains("super-secret-token"));
        Path certDir = Files.createTempDirectory("zettuce_java_tls_");
        Path genScript = Path.of("tests/gen_test_certs.py");
        if (!Files.exists(genScript)) {
            genScript = Path.of("../tests/gen_test_certs.py");
        }
        Process genProc = new ProcessBuilder("python3", genScript.toAbsolutePath().toString(), certDir.toString())
                .redirectErrorStream(true).start();
        String genOut = new String(genProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        check("gen_test_certs.py exited 0: " + genOut, genProc.waitFor() == 0);

        String caCrt = certDir.resolve("ca.crt").toString();
        String otherCa = certDir.resolve("other_ca.crt").toString();
        String srvCrt = certDir.resolve("server.crt").toString();
        String srvKey = certDir.resolve("server.key").toString();
        String cliCrt = certDir.resolve("client.crt").toString();
        String cliKey = certDir.resolve("client.key").toString();

        int[] tlsPortBox = new int[1];
        int[] mtlsPortBox = new int[1];
        Process tlsSrv = startFakeRespServerTls(tlsPortBox, srvCrt, srvKey, null, null);
        Process mtlsSrv = startFakeRespServerTls(mtlsPortBox, srvCrt, srvKey, caCrt, "jrot:pw-v1");
        int tlsPort = tlsPortBox[0];
        int mtlsPort = mtlsPortBox[0];
        String prevFallback = System.getProperty("zettuce.force.java.fallback");
        String[] activePass = new String[] { "pw-v1" };
        int passSeq = 1;
        try {
            // Run the exact same TLS/mTLS + CredentialsProvider rotation matrix on BOTH native OpenSSL and pure-Java JSSE!
            for (boolean forceJava : new boolean[] { false, true }) {
                if (!forceJava && !Zettuce.isNativeAvailable()) {
                    continue;
                }
                if (forceJava) {
                    System.setProperty("zettuce.force.java.fallback", "true");
                } else {
                    System.clearProperty("zettuce.force.java.fallback");
                }
                String tag = forceJava ? "JSSE" : "Native-OpenSSL";

                TlsOptions fullTls = TlsOptions.builder()
                        .caCertFile(caCrt)
                        .verifyMode(TlsOptions.VerifyMode.FULL)
                        .minVersion(TlsOptions.TlsVersion.TLS_1_2)
                        .build();

                // 1. Refuse cleartext RDMA / UNIX when TLS enabled
                boolean rdmaRejected = false;
                try (ValkeyRdmaConnection ignored = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.RDMA).tls(fullTls).build())) {
                    // should fail
                } catch (RdmaException expected) {
                    rdmaRejected = true;
                }
                check(tag + " TLS rejects RDMA transport", rdmaRejected);

                // 2. IP SAN + AUTO -> TLS-TCP on tcpFallbackPort (even when primary RDMA port is closed)
                int nonTlsPort;
                try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
                    nonTlsPort = ss.getLocalPort();
                }
                RdmaConnectionOptions autoTlsOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.AUTO)
                        .tcpFallbackPort(tlsPort)
                        .tls(fullTls)
                        .ioTimeout(Duration.ofSeconds(3))
                        .build();
                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", nonTlsPort, autoTlsOpts)) {
                    check(tag + " isTls()==true", c.isTls());
                    check(tag + " SET", "OK".equals(c.set("jtls:" + tag, "ok-val")));
                    c.reconnect();
                    check(tag + " GET after AUTO+TLS reconnect", "ok-val".equals(c.get("jtls:" + tag)));
                }

                // 3. DNS SNI + TLS 1.3
                TlsOptions sniTls = TlsOptions.builder()
                        .caCertFile(caCrt)
                        .sniHost("localhost")
                        .minVersion(TlsOptions.TlsVersion.TLS_1_3)
                        .build();
                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP).tls(sniTls).build())) {
                    check(tag + " TLS 1.3 + SNI PING", "PONG".equals(c.ping()));
                }

                // 4. Wrong SNI fails FULL, succeeds CA_ONLY
                boolean wrongSniFailed = false;
                try (ValkeyRdmaConnection ignored = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP)
                                .tls(TlsOptions.builder().caCertFile(caCrt).sniHost("wrong.example.com").build())
                                .connectTimeout(Duration.ofSeconds(2)).build())) {
                    // should fail
                } catch (RdmaException expected) {
                    wrongSniFailed = true;
                }
                check(tag + " wrong SNI fails VERIFY_FULL", wrongSniFailed);

                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP)
                                .tls(TlsOptions.builder().caCertFile(caCrt).sniHost("wrong.example.com")
                                        .verifyMode(TlsOptions.VerifyMode.CA_ONLY).build())
                                .build())) {
                    check(tag + " wrong SNI passes CA_ONLY", "PONG".equals(c.ping()));
                }

                // 5. Untrusted CA fails FULL, succeeds NONE
                boolean badCaFailed = false;
                try (ValkeyRdmaConnection ignored = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP)
                                .tls(TlsOptions.builder().caCertFile(otherCa).build())
                                .connectTimeout(Duration.ofSeconds(2)).build())) {
                    // should fail
                } catch (RdmaException expected) {
                    badCaFailed = true;
                }
                check(tag + " untrusted CA fails VERIFY_FULL", badCaFailed);

                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", tlsPort,
                        RdmaConnectionOptions.builder().transport(RdmaConnectionOptions.Transport.TCP)
                                .tls(TlsOptions.builder().caCertFile(otherCa).verifyMode(TlsOptions.VerifyMode.NONE).build())
                                .build())) {
                    check(tag + " untrusted CA passes VERIFY_NONE", "PONG".equals(c.ping()));
                }

                // 6. mTLS + dynamic CredentialsProvider rotation across reconnect
                TlsOptions mtlsOpts = TlsOptions.builder()
                        .caCertFile(caCrt)
                        .clientCert(cliCrt, cliKey)
                        .build();
                AtomicInteger credCalls = new AtomicInteger(0);
                CredentialsProvider provider = () -> {
                    credCalls.incrementAndGet();
                    return Credentials.of("jrot", activePass[0]);
                };
                RdmaConnectionOptions rotOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .tls(mtlsOpts)
                        .credentialsProvider(provider)
                        .ioTimeout(Duration.ofSeconds(3))
                        .build();
                try (ValkeyRdmaConnection c = Zettuce.connect("127.0.0.1", mtlsPort, rotOpts)) {
                    check(tag + " mTLS initial credCalls==1", credCalls.get() == 1);
                    check(tag + " mTLS SET", "OK".equals(c.set("jmtls:" + tag, "v1")));
                    String nextPass = "pw-v" + (++passSeq);
                    c.execute("FAKE", "REQUIRE_AUTH", "jrot", nextPass);
                    activePass[0] = nextPass;
                    c.reconnect();
                    check(tag + " mTLS reconnect invoked provider", credCalls.get() == 2);
                    check(tag + " mTLS GET after cred rotation", "v1".equals(c.get("jmtls:" + tag)));

                    // Native-only Cluster & Sentinel over mTLS + CredentialsProvider
                    if (!forceJava) {
                        c.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", Integer.toString(mtlsPort));
                        c.execute("FAKE", "SET_SENTINEL_MASTER", "j-tls-m", "127.0.0.1", Integer.toString(mtlsPort));
                        try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", mtlsPort, rotOpts)) {
                            check("Native Cluster mTLS SET", "OK".equals(cl.set("jcl:tls", "ok-cl")));
                            check("Native Cluster mTLS GET", "ok-cl".equals(cl.get("jcl:tls")));
                        }
                        ValkeyRdmaSentinel.HostPort hp = ValkeyRdmaSentinel.resolveMaster(
                                "127.0.0.1", mtlsPort, "j-tls-m", Duration.ofSeconds(3),
                                RdmaConnectionOptions.Transport.TCP, null, null, mtlsOpts, provider);
                        check("Native Sentinel mTLS master", "127.0.0.1".equals(hp.host()) && hp.port() == mtlsPort);
                    }
                }
            }
        } finally {
            if (prevFallback == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prevFallback);
            }
            stopServer(tlsSrv);
            stopServer(mtlsSrv);
            try (var s = Files.walk(certDir)) {
                s.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try { Files.deleteIfExists(p); } catch (Exception ignored) {}
                });
            }
        }
        System.out.println("  [PASS] testPhase1TlsAndCredentialRotation (Native OpenSSL + JSSE TLS/mTLS, Cluster, Sentinel, CredentialsProvider)");
    }

    private static void testPhase2ReadFromAndLiveSentinelFailover() throws Exception {
        int[] pm1Box = new int[1], pm2Box = new int[1], pr1Box = new int[1], pr2Box = new int[1], psBox = new int[1];
        Process srvM1 = startFakeRespServer(pm1Box);
        Process srvM2 = startFakeRespServer(pm2Box);
        Process srvR1 = startFakeRespServer(pr1Box);
        Process srvR2 = startFakeRespServer(pr2Box);
        Process srvS = startFakeRespServer(psBox);
        int pm1 = pm1Box[0], pm2 = pm2Box[0], pr1 = pr1Box[0], pr2 = pr2Box[0], ps = psBox[0];
        try {
            RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();
            try (ValkeyRdmaConnection ctlM1 = Zettuce.connect("127.0.0.1", pm1, tcpOpts);
                 ValkeyRdmaConnection ctlM2 = Zettuce.connect("127.0.0.1", pm2, tcpOpts);
                 ValkeyRdmaConnection ctlR1 = Zettuce.connect("127.0.0.1", pr1, tcpOpts);
                 ValkeyRdmaConnection ctlR2 = Zettuce.connect("127.0.0.1", pr2, tcpOpts);
                 ValkeyRdmaConnection ctlS = Zettuce.connect("127.0.0.1", ps, tcpOpts)) {

                ctlM1.set("rf:k", "from-m1");
                ctlM2.set("rf:k", "from-m2");
                ctlR1.set("rf:k", "from-r1");
                ctlR2.set("rf:k", "from-r2");

                // 1. Standalone Master-Replica pool via INFO REPLICATION discovery (works in both native + pure-Java fallback!)
                ctlM1.execute("FAKE", "SET_INFO_REPLICAS", "127.0.0.1", Integer.toString(pr1), "127.0.0.1", Integer.toString(pr2));
                RdmaConnectionOptions mrOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .readFrom(ReadFrom.REPLICA_PREFERRED)
                        .ioTimeout(Duration.ofSeconds(3))
                        .build();
                try (ValkeyRdmaMasterReplicaPool mrPool = ValkeyRdmaMasterReplicaPool.discoverFromMaster("127.0.0.1", pm1, mrOpts, 2)) {
                    check("MasterReplica discovered 2 replicas", mrPool.replicas().size() == 2);
                    int sawR1 = 0, sawR2 = 0;
                    for (int i = 0; i < 6; i++) {
                        String v = mrPool.get("rf:k");
                        if ("from-r1".equals(v)) sawR1++;
                        else if ("from-r2".equals(v)) sawR2++;
                    }
                    check("MasterReplica REPLICA_PREFERRED balanced across r1 & r2", sawR1 >= 2 && sawR2 >= 2);
                    mrPool.set("mr:w", "on-m1");
                    check("MasterReplica write landed on m1", "on-m1".equals(ctlM1.get("mr:w")));
                }

                // Regression: strict ReadFrom.REPLICA with 1 dead + 1 healthy replica retries remaining replica (never master)
                int deadRepPort;
                try (java.net.ServerSocket ss = new java.net.ServerSocket(0)) {
                    deadRepPort = ss.getLocalPort();
                }
                RdmaConnectionOptions strictRepOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .readFrom(ReadFrom.REPLICA)
                        .connectTimeout(Duration.ofMillis(500))
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();
                try (ValkeyRdmaMasterReplicaPool strictRepPool = new ValkeyRdmaMasterReplicaPool(
                        new ValkeyRdmaSentinel.HostPort("127.0.0.1", pm1),
                        List.of(new ValkeyRdmaSentinel.HostPort("127.0.0.1", deadRepPort),
                                new ValkeyRdmaSentinel.HostPort("127.0.0.1", pr1)),
                        strictRepOpts, 2)) {
                    for (int i = 0; i < 6; i++) {
                        check("strict REPLICA with 1 dead + 1 live replica succeeded on r1 #" + i,
                                "from-r1".equals(strictRepPool.get("rf:k")));
                    }
                }

                // 2. Native Cluster ReadFrom + Live Sentinel Failover Pool
                if (Zettuce.isNativeAvailable()) {
                    ctlM1.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", Integer.toString(pm1));
                    ctlM1.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383",
                            "127.0.0.1", Integer.toString(pr1), "127.0.0.1", Integer.toString(pr2));
                    ctlR1.execute("FAKE", "SET_REPLICA", "127.0.0.1", Integer.toString(pm1));
                    ctlR2.execute("FAKE", "SET_REPLICA", "127.0.0.1", Integer.toString(pm1));

                    try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", pm1, mrOpts)) {
                        check("Cluster initial ReadFrom == REPLICA_PREFERRED", cl.getReadFrom() == ReadFrom.REPLICA_PREFERRED);
                        int sawR1 = 0, sawR2 = 0;
                        for (int i = 0; i < 6; i++) {
                            String v = cl.get("rf:k");
                            if ("from-r1".equals(v)) sawR1++;
                            else if ("from-r2".equals(v)) sawR2++;
                        }
                        check("Cluster REPLICA_PREFERRED balanced across r1 & r2", sawR1 >= 2 && sawR2 >= 2);
                        check("Cluster write routes to master", "OK".equals(cl.set("cl:w", "m1-ok")));
                        check("Cluster write landed on m1", "m1-ok".equals(ctlM1.get("cl:w")));

                        cl.setReadFrom(ReadFrom.MASTER);
                        check("Cluster MASTER reads from m1", "from-m1".equals(cl.get("rf:k")));
                    }

                    // Clear replica role enforcement for standalone Sentinel replica read
                    ctlR1.execute("FAKE", "SET_REPLICA", "OFF");
                    ctlS.execute("FAKE", "SET_SENTINEL_MASTER", "jmaster", "127.0.0.1", Integer.toString(pm1));
                    ctlS.execute("FAKE", "SET_SENTINEL_REPLICAS", "jmaster",
                            "127.0.0.1", Integer.toString(pr1), "slave",
                            "127.0.0.1", "6398", "slave,s_down");

                    try (ValkeyRdmaSentinelPool sp = new ValkeyRdmaSentinelPool(
                            List.of(new ValkeyRdmaSentinel.HostPort("127.0.0.1", ps)),
                            "jmaster", Duration.ofMillis(500), mrOpts, 2, 2,
                            Duration.ofSeconds(3), Duration.ofSeconds(30), null, null, null, null)) {
                        check("SentinelPool initial master == pm1", sp.currentMaster().port() == pm1);
                        check("SentinelPool filtered unhealthy replica", sp.replicas().size() == 1 && sp.replicas().get(0).port() == pr1);
                        check("SentinelPool REPLICA_PREFERRED reads from r1", "from-r1".equals(sp.get("rf:k")));
                        sp.set("sp:before", "v1");
                        check("SentinelPool write before failover landed on m1", "v1".equals(ctlM1.get("sp:before")));

                        // Trigger live +switch-master promotion from m1 -> m2
                        Thread.sleep(80);
                        ctlS.execute("FAKE", "SWITCH_MASTER", "jmaster", "127.0.0.1", Integer.toString(pm2));
                        long deadline = System.currentTimeMillis() + 3000;
                        while (System.currentTimeMillis() < deadline && sp.currentMaster().port() != pm2) {
                            Thread.sleep(15);
                        }
                        check("SentinelPool switched master live to pm2", sp.currentMaster().port() == pm2);
                        sp.set("sp:after", "v2");
                        check("SentinelPool write after failover landed on m2", "v2".equals(ctlM2.get("sp:after")));

                        // Regression: withMaster() retries after READONLY error when old master is demoted silently
                        ctlM2.execute("FAKE", "SET_REPLICA", "127.0.0.1", Integer.toString(pm1));
                        ctlS.execute("FAKE", "SET_SENTINEL_MASTER", "jmaster", "127.0.0.1", Integer.toString(pm1));
                        sp.set("sp:ro-retry", "v3");
                        check("SentinelPool withMaster retried READONLY onto m1", "v3".equals(ctlM1.get("sp:ro-retry")));
                        ctlM2.execute("FAKE", "SET_REPLICA", "OFF");
                    }

                    // Regression: borrowForRead() under ReadFrom.MASTER must NOT fall back to a replica on pool exhaustion
                    RdmaConnectionOptions masterOnlyOpts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .readFrom(ReadFrom.MASTER)
                            .ioTimeout(Duration.ofSeconds(3))
                            .build();
                    try (ValkeyRdmaSentinelPool strictMasterPool = new ValkeyRdmaSentinelPool(
                            List.of(new ValkeyRdmaSentinel.HostPort("127.0.0.1", ps)),
                            "jmaster", Duration.ofSeconds(10), masterOnlyOpts, 1, 1,
                            Duration.ofMillis(120), Duration.ofSeconds(30), null, null, null, null)) {
                        try (ValkeyRdmaConnection held = strictMasterPool.borrowMaster()) {
                            boolean threw = false;
                            try (ValkeyRdmaConnection unexpected = strictMasterPool.borrowForRead()) {
                                // should not succeed via replica fallback
                            } catch (RdmaException expected) {
                                threw = true;
                            }
                            check("SentinelPool borrowForRead under ReadFrom.MASTER never falls back to replica", threw);
                        }
                    }
                }
            }
        } finally {
            stopServer(srvM1);
            stopServer(srvM2);
            stopServer(srvR1);
            stopServer(srvR2);
            stopServer(srvS);
        }
        System.out.println("  [PASS] testPhase2ReadFromAndLiveSentinelFailover (Cluster ReadFrom, MasterReplica INFO, SentinelPool +switch-master)");
    }

    private static void testPhase3ClusterScaling() throws Exception {
        int[] paBox = new int[1], pbBox = new int[1], pcBox = new int[1];
        Process srvA = startFakeRespServer(paBox);
        Process srvB = startFakeRespServer(pbBox);
        Process srvC = startFakeRespServer(pcBox);
        int pa = paBox[0], pb = pbBox[0], pc = pcBox[0];
        String prevFallback = System.getProperty("zettuce.force.java.fallback");
        try {
            RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();
            // Pick deterministic cross-shard keys
            String ka1 = null, ka2 = null, kaList = null, kb1 = null, kb2 = null;
            for (int i = 0; i < 1000 && (kaList == null || kb2 == null); i++) {
                String cand = "jp3:k:" + i;
                int s = Zettuce.keySlot(cand);
                if (s <= 8191) {
                    if (ka1 == null) ka1 = cand;
                    else if (ka2 == null) ka2 = cand;
                    else if (kaList == null) kaList = cand;
                } else {
                    if (kb1 == null) kb1 = cand;
                    else if (kb2 == null) kb2 = cand;
                }
            }
            String paS = Integer.toString(pa), pbS = Integer.toString(pb), pcS = Integer.toString(pc);

            boolean[] modes = Zettuce.isNativeAvailable() ? new boolean[] { false, true } : new boolean[] { true };
            for (boolean forceJava : modes) {
                String tag = forceJava ? "java-cluster-fallback" : "native-c-cluster";
                if (forceJava) {
                    System.setProperty("zettuce.force.java.fallback", "true");
                } else {
                    System.clearProperty("zettuce.force.java.fallback");
                }
                try (ValkeyRdmaConnection ctlA = Zettuce.connect("127.0.0.1", pa, tcpOpts);
                     ValkeyRdmaConnection ctlB = Zettuce.connect("127.0.0.1", pb, tcpOpts);
                     ValkeyRdmaConnection ctlC = Zettuce.connect("127.0.0.1", pc, tcpOpts)) {
                    ctlA.execute("FAKE", "RESET");
                    ctlB.execute("FAKE", "RESET");
                    ctlC.execute("FAKE", "RESET");
                    ctlA.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", paS, "8192", "16383", "127.0.0.1", pbS);
                    ctlB.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", paS, "8192", "16383", "127.0.0.1", pbS);
                    ctlC.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", paS, "8192", "16383", "127.0.0.1", pbS);

                    RdmaConnectionOptions clOpts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .ioTimeout(Duration.ofSeconds(3))
                            .connectionsPerNode(4)
                            .build();
                    try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", pa, clOpts)) {
                        check("[" + tag + "] connectionsPerNode == 4", cl.getConnectionsPerNode() == 4);

                        // CLU-1: Same-shard 2-thread parallelism
                        cl.set(ka1, "hotval");
                        ctlA.execute("FAKE", "DELAY_REPLY", "200", "GET", "2");
                        final String kHot = ka1;
                        long t0 = System.nanoTime();
                        try (ExecutorService ex = Executors.newFixedThreadPool(2)) {
                            Future<String> f1 = ex.submit(() -> cl.get(kHot));
                            Future<String> f2 = ex.submit(() -> cl.get(kHot));
                            check("[" + tag + "] CLU-1 f1", "hotval".equals(f1.get()));
                            check("[" + tag + "] CLU-1 f2", "hotval".equals(f2.get()));
                        }
                        long ms = (System.nanoTime() - t0) / 1_000_000L;
                        check("[" + tag + "] CLU-1 same-shard overlap (" + ms + "ms < 360ms)", ms < 360);

                        // CLU-3: Cross-slot scatter-gather MSET/MGET/DEL
                        Map<String, String> kv = new java.util.LinkedHashMap<>();
                        kv.put(ka1, "va1");
                        kv.put(kb1, "vb1");
                        kv.put(ka2, "va2");
                        kv.put(kb2, "vb2");
                        cl.mset(kv);
                        List<String> got = cl.mget(List.of(kb2, ka1, "jp3:missing", kb1, ka2));
                        check("[" + tag + "] CLU-3 MGET order",
                                List.of("vb2", "va1").equals(got.subList(0, 2))
                                        && got.get(2) == null
                                        && "vb1".equals(got.get(3))
                                        && "va2".equals(got.get(4)));

                        // CLU-2: Cluster pipelined batch with WRONGTYPE + mid-batch ASK redirect
                        cl.execute(kaList, "LPUSH", kaList, "item");
                        ctlC.set(kb1, "ask-c-val");
                        ctlB.execute("FAKE", "REDIRECT", "ASK " + Zettuce.keySlot(kb1) + " 127.0.0.1:" + pc, "GET", "1");
                        List<Object> breps = cl.batch()
                                .get(ka1)
                                .get(kb1)
                                .get(kaList)
                                .get(kb2)
                                .execute();
                        check("[" + tag + "] CLU-2 batch size == 4", breps.size() == 4);
                        check("[" + tag + "] CLU-2 batch[0] == va1", "va1".equals(breps.get(0)));
                        check("[" + tag + "] CLU-2 batch[1] followed ASK to C", "ask-c-val".equals(breps.get(1)));
                        check("[" + tag + "] CLU-2 batch[2] preserved WRONGTYPE",
                                breps.get(2) instanceof ValkeyCommandException vce && vce.getMessage().contains("WRONGTYPE"));
                        check("[" + tag + "] CLU-2 batch[3] == vb2", "vb2".equals(breps.get(3)));

                        check("[" + tag + "] CLU-3 del(List) == 4",
                                cl.del(List.of(ka1, kb1, ka2, kb2)) == 4L);

                        // Regression: cluster batch rejects MULTI/WATCH
                        boolean txRejected = false;
                        try {
                            cl.batch().command(ka1, "MULTI");
                        } catch (IllegalArgumentException expected) {
                            txRejected = true;
                        }
                        check("[" + tag + "] cluster batch rejects MULTI", txRejected);

                        // Regression: mid-batch MOVED redirect follows hint
                        ctlC.set(kb2, "moved-java-c");
                        ctlB.execute("FAKE", "REDIRECT", "MOVED " + Zettuce.keySlot(kb2) + " 127.0.0.1:" + pc, "GET", "1");
                        List<Object> mReps = cl.batch().get(kb2).execute();
                        check("[" + tag + "] CLU-2 mid-batch MOVED routed to C",
                                mReps.size() == 1 && "moved-java-c".equals(mReps.get(0)));

                        // Regression: RetryPolicy.SAFE_ONLY never replays non-idempotent INCRBY after mid-flight drop
                        ctlA.execute("FAKE", "APPLY_AND_DROP", "INCRBY", "1");
                        boolean dropped = false;
                        try {
                            cl.incrBy(ka2, 1);
                        } catch (ValkeyCommandException wrong) {
                            throw new AssertionError("Expected transport RdmaException, not ValkeyCommandException", wrong);
                        } catch (RdmaException expected) {
                            dropped = true;
                        }
                        check("[" + tag + "] APPLY_AND_DROP INCRBY threw RdmaException", dropped);
                        check("[" + tag + "] INCRBY applied exactly once (no replay)", "1".equals(ctlA.get(ka2)));

                        ctlA.execute("FAKE", "APPLY_AND_DROP", "INCRBY", "1");
                        List<Object> dropBatch = cl.batch().incrBy(ka2, 1).execute();
                        check("[" + tag + "] batch APPLY_AND_DROP INCRBY returned transport RdmaException (not ValkeyCommandException)",
                                dropBatch.size() == 1
                                        && dropBatch.get(0) instanceof RdmaException
                                        && !(dropBatch.get(0) instanceof ValkeyCommandException));
                        check("[" + tag + "] batch INCRBY applied exactly once (total == 2)", "2".equals(ctlA.get(ka2)));

                        // CLU-4: Periodic background topology refresh discovers 3rd shard automatically
                        cl.refreshSlots();
                        check("[" + tag + "] nodeCount == 2 before bg refresh", cl.nodeCount() == 2);
                        ctlA.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "5460", "127.0.0.1", paS,
                                "5461", "10922", "127.0.0.1", pbS, "10923", "16383", "127.0.0.1", pcS);
                        ctlB.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "5460", "127.0.0.1", paS,
                                "5461", "10922", "127.0.0.1", pbS, "10923", "16383", "127.0.0.1", pcS);
                        ctlC.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "5460", "127.0.0.1", paS,
                                "5461", "10922", "127.0.0.1", pbS, "10923", "16383", "127.0.0.1", pcS);
                        cl.setTopologyRefreshInterval(Duration.ofMillis(80));
                        long deadline = System.currentTimeMillis() + 2500;
                        while (System.currentTimeMillis() < deadline && cl.nodeCount() != 3) {
                            Thread.sleep(20);
                        }
                        check("[" + tag + "] CLU-4 bg refresh discovered 3rd shard", cl.nodeCount() == 3);
                        cl.setTopologyRefreshInterval(Duration.ZERO);

                        // Regression (MUST-FIX #2): demote former master A to replica of B -> reused node MUST send READONLY!
                        ctlA.set(ka1, "from-demoted-a");
                        ctlB.set(ka1, "from-master-b");
                        ctlA.execute("FAKE", "SET_REPLICA", "127.0.0.1", pbS);
                        ctlB.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pbS);
                        ctlB.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", paS);
                        ctlA.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pbS);
                        ctlA.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", paS);
                        ctlC.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pbS);
                        ctlC.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", paS);
                        cl.refreshSlots();
                        cl.setReadFrom(ReadFrom.REPLICA);
                        check("[" + tag + "] demoted former master A serves ReadFrom.REPLICA with READONLY",
                                "from-demoted-a".equals(cl.get(ka1)));
                        ctlA.execute("FAKE", "SET_REPLICA", "OFF");
                    }
                }
            }
        } finally {
            if (prevFallback == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prevFallback);
            }
            stopServer(srvA);
            stopServer(srvB);
            stopServer(srvC);
        }
        System.out.println("  [PASS] testPhase3ClusterScaling (Native C + Java fallback: CLU-1 pool, CLU-2 batch+ASK, CLU-3 mget/mset/del, CLU-4 bg refresh)");
    }

    private static void testPhase4ObservabilityAndClientCache() throws Exception {
        // 1. OBS-1: Lock-free LatencyHistogram accuracy, bounds, overflow, reset & 8-thread stress
        LatencyHistogram hist = new LatencyHistogram();
        check("empty histogram count == 0", hist.snapshot().count() == 0);
        for (int us = 1; us <= 10_000; us++) {
            hist.recordNanos(us * 1_000L);
        }
        LatencyHistogram.Snapshot s = hist.snapshot();
        check("histogram count == 10000", s.count() == 10_000L);
        check("histogram min == 1us", s.minNanos() == 1_000L);
        check("histogram max == 10ms", s.maxNanos() == 10_000_000L);
        check("p50 within 4% of 5ms (got " + s.p50Micros() + "us)", Math.abs(s.p50Micros() - 5000.0) <= 200.0);
        check("p90 within 4% of 9ms (got " + s.p90Micros() + "us)", Math.abs(s.p90Micros() - 9000.0) <= 360.0);
        check("p99 within 4% of 9.9ms (got " + s.p99Micros() + "us)", Math.abs(s.p99Micros() - 9900.0) <= 400.0);
        check("monotonic percentiles",
                s.p50Nanos() <= s.p90Nanos() && s.p90Nanos() <= s.p99Nanos()
                        && s.p99Nanos() <= s.p999Nanos() && s.p999Nanos() <= s.maxNanos());
        // Overflow >60s sample
        hist.recordNanos(120_000_000_000L);
        check("overflow max == 120s", hist.snapshot().maxNanos() == 120_000_000_000L);
        hist.reset();
        check("reset clears count", hist.snapshot().count() == 0L);

        // 8-thread contention test
        ExecutorService exec = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futs = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                final int tid = t;
                futs.add(exec.submit(() -> {
                    for (int i = 1; i <= 25_000; i++) {
                        hist.recordNanos((long) (i + tid * 10) * 100L);
                    }
                }));
            }
            for (Future<?> f : futs) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            exec.shutdownNow();
        }
        LatencyHistogram.Snapshot cs = hist.snapshot();
        check("8-thread histogram exact count == 200000", cs.count() == 200_000L);
        check("8-thread monotonic percentiles", cs.p50Nanos() <= cs.p99Nanos() && cs.p99Nanos() <= cs.maxNanos());

        // 2. OBS-2 (CommandListener + LatencyRecorder) & CSC-1 (ZettuceClientCache) on BOTH Native C and Java fallback
        int[] portBox = new int[1];
        Process srv = startFakeRespServer(portBox);
        int port = portBox[0];
        String prevFallback = System.getProperty("zettuce.force.java.fallback");
        boolean[] modes = RdmaNative.isNativeAvailable() ? new boolean[] { false, true } : new boolean[] { true };
        try {
            for (boolean forceJava : modes) {
                if (forceJava) {
                    System.setProperty("zettuce.force.java.fallback", "true");
                } else {
                    System.clearProperty("zettuce.force.java.fallback");
                }
                String tag = forceJava ? "java-fallback" : "native-c";

                // OBS-2: CommandListener token propagation + LatencyRecorder + error recording
                CommandListener.LatencyRecorder recorder = new CommandListener.LatencyRecorder();
                AtomicInteger startCalls = new AtomicInteger();
                AtomicInteger okTokens = new AtomicInteger();
                AtomicInteger errCalls = new AtomicInteger();
                CommandListener composite = new CommandListener() {
                    @Override
                    public Object onCommandStart(CommandContext ctx) {
                        startCalls.incrementAndGet();
                        return "tok-" + ctx.command();
                    }

                    @Override
                    public void onCommandSuccess(CommandContext ctx, Object token, long durationNanos) {
                        if (("tok-" + ctx.command()).equals(token)) {
                            okTokens.incrementAndGet();
                        }
                        recorder.onCommandSuccess(ctx, token, durationNanos);
                    }

                    @Override
                    public void onCommandError(CommandContext ctx, Object token, long durationNanos, Throwable error) {
                        errCalls.incrementAndGet();
                        recorder.onCommandError(ctx, token, durationNanos, error);
                    }
                };
                RdmaConnectionOptions obsOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .commandListener(composite)
                        .build();
                try (ValkeyRdmaConnection conn = ValkeyRdmaClient.create("127.0.0.1", port, obsOpts).connect()) {
                    conn.execute("FLUSHDB");
                    check("[" + tag + "] ping", "PONG".equals(conn.ping()));
                    conn.set("obs:k", "v1");
                    check("[" + tag + "] get", "v1".equals(conn.get("obs:k")));
                    List<Object> bres = conn.batch().ping().get("obs:k").execute();
                    check("[" + tag + "] batch size == 2", bres.size() == 2);
                    conn.execute("LPUSH", "obs:list", "x");
                    boolean threw = false;
                    try {
                        conn.get("obs:list");
                    } catch (ValkeyCommandException expected) {
                        threw = true;
                    }
                    check("[" + tag + "] WRONGTYPE threw ValkeyCommandException", threw);
                }
                check("[" + tag + "] startCalls >= 5", startCalls.get() >= 5);
                check("[" + tag + "] okTokens >= 4", okTokens.get() >= 4);
                check("[" + tag + "] errCalls == 1", errCalls.get() == 1);
                check("[" + tag + "] recorder captured GET histogram", recorder.histogramFor("GET") != null
                        && recorder.histogramFor("GET").snapshot().count() >= 2);
                check("[" + tag + "] recorder captured BATCH histogram", recorder.histogramFor("BATCH") != null
                        && recorder.histogramFor("BATCH").snapshot().count() == 1);
                check("[" + tag + "] recorder totalErrors == 1", recorder.totalErrors() == 1L);

                // Throwing listener must NEVER break command execution
                CommandListener buggy = new CommandListener() {
                    @Override
                    public Object onCommandStart(CommandContext ctx) {
                        throw new IllegalStateException("buggy listener");
                    }

                    @Override
                    public void onCommandSuccess(CommandContext ctx, Object token, long durationNanos) {
                        throw new IllegalStateException("buggy listener");
                    }
                };
                RdmaConnectionOptions buggyOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .commandListener(buggy)
                        .build();
                try (ValkeyRdmaConnection conn = ValkeyRdmaClient.create("127.0.0.1", port, buggyOpts).connect()) {
                    check("[" + tag + "] buggy listener did not break PING", "PONG".equals(conn.ping()));
                }

                // SHOULD-FIX #1 regression: Cluster CommandListener covers GET/SET/INCRBY/BATCH/MGET/MSET/DEL
                CommandListener.LatencyRecorder cluRec = new CommandListener.LatencyRecorder();
                RdmaConnectionOptions cluObsOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .commandListener(cluRec)
                        .build();
                try (ValkeyRdmaClusterClient ccl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, cluObsOpts)) {
                    ccl.set("clu:obs:k", "v");
                    check("[" + tag + "] cluster get", "v".equals(ccl.get("clu:obs:k")));
                    check("[" + tag + "] cluster incrBy", ccl.incrBy("clu:obs:n", 2L) >= 2L);
                    ccl.batch().get("clu:obs:k").execute();
                    ccl.mset(Map.of("clu:obs:m1", "a", "clu:obs:m2", "b"));
                    ccl.mget(List.of("clu:obs:m1", "clu:obs:m2"));
                    ccl.del(List.of("clu:obs:m1", "clu:obs:m2"));
                }
                check("[" + tag + "] cluster listener recorded SET", cluRec.histogramFor("SET") != null);
                check("[" + tag + "] cluster listener recorded GET", cluRec.histogramFor("GET") != null);
                check("[" + tag + "] cluster listener recorded INCRBY", cluRec.histogramFor("INCRBY") != null);
                check("[" + tag + "] cluster listener recorded BATCH (batch+mset+mget+del)",
                        cluRec.histogramFor("BATCH") != null && cluRec.histogramFor("BATCH").snapshot().count() == 4L);

                // CSC-1: ZettuceClientCache with RESP3 CLIENT TRACKING, PREFIX, maxEntries, FLUSHDB, disconnect-flush & TTL
                RdmaConnectionOptions tcpOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .connectTimeout(Duration.ofSeconds(2))
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();
                try (ValkeyRdmaConnection ctl = ValkeyRdmaClient.create("127.0.0.1", port, tcpOpts).connect();
                     ValkeyRdmaPool pool = ValkeyRdmaClient.create("127.0.0.1", port, tcpOpts).createPool(4)) {
                    ctl.execute("FLUSHDB");
                    ctl.set("app:k1", "v1");
                    ctl.set("app:k2", "v2");
                    ctl.set("app:k3", "v3");
                    ctl.set("app:k4", "v4");
                    ctl.set("other:x", "ox1");

                    ZettuceClientCache.Config cfg = ZettuceClientCache.Config.builder()
                            .maxEntries(3)
                            .prefixes("app:")
                            .reconnectDelay(Duration.ofMillis(40))
                            .build();
                    try (ZettuceClientCache<String, String> cache = ZettuceClientCache.forStrings(
                            pool, "127.0.0.1", port, tcpOpts, cfg)) {
                        check("[" + tag + "] tracking active immediately", cache.isTrackingActive());
                        ctl.execute("FAKE", "CLEAR_LOG");

                        // 1st GET -> miss (loads from Valkey); 2nd GET -> local cache HIT (0 extra server GETs!)
                        check("[" + tag + "] miss loads v1", "v1".equals(cache.get("app:k1")));
                        check("[" + tag + "] hit returns v1", "v1".equals(cache.get("app:k1")));
                        check("[" + tag + "] hit count == 1", cache.stats().hits() == 1L);
                        check("[" + tag + "] server saw only 1 GET for app:k1",
                                ((Number) ctl.execute("FAKE", "COUNT", "GET")).longValue() == 1L);

                        // Untracked prefix is NEVER cached locally
                        check("[" + tag + "] untracked key loads ox1", "ox1".equals(cache.get("other:x")));
                        ctl.set("other:x", "ox2");
                        check("[" + tag + "] untracked key bypasses local cache", "ox2".equals(cache.get("other:x")));

                        // Server mutation pushes RESP3 invalidate -> cache reloads fresh v1-updated!
                        ctl.set("app:k1", "v1-updated");
                        long invDeadline = System.currentTimeMillis() + 2000;
                        while (System.currentTimeMillis() < invDeadline && cache.stats().invalidations() == 0L) {
                            Thread.sleep(15);
                        }
                        check("[" + tag + "] received RESP3 invalidation push", cache.stats().invalidations() >= 1L);
                        check("[" + tag + "] reloaded v1-updated after invalidation",
                                "v1-updated".equals(cache.get("app:k1")));

                        // Bounded maxEntries=3 eviction
                        cache.get("app:k2");
                        cache.get("app:k3");
                        cache.get("app:k4");
                        check("[" + tag + "] bounded size <= 3", cache.size() <= 3);

                        // FLUSHDB sends RESP3 invalidate null -> full cache flush
                        long flushesBefore = cache.stats().flushes();
                        ctl.execute("FLUSHDB");
                        long flDeadline = System.currentTimeMillis() + 2000;
                        while (System.currentTimeMillis() < flDeadline && cache.stats().flushes() == flushesBefore) {
                            Thread.sleep(15);
                        }
                        check("[" + tag + "] FLUSHDB flushed entire local cache", cache.size() == 0);

                        // Disconnect-Flush Safety Invariant: drop tracking conn -> immediate flush + reconnect!
                        long invBeforeWarm = cache.stats().invalidations();
                        ctl.set("app:k1", "before-drop");
                        long warmInvDeadline = System.currentTimeMillis() + 2000;
                        while (System.currentTimeMillis() < warmInvDeadline
                                && cache.stats().invalidations() == invBeforeWarm) {
                            Thread.sleep(10);
                        }
                        check("[" + tag + "] cache warmed with before-drop", "before-drop".equals(cache.get("app:k1")));
                        check("[" + tag + "] size == 1 before drop", cache.size() == 1);
                        ctl.execute("FAKE", "DROP_TRACKING");
                        long dropDeadline = System.currentTimeMillis() + 2500;
                        while (System.currentTimeMillis() < dropDeadline && cache.stats().disconnectFlushes() == 0L) {
                            Thread.sleep(15);
                        }
                        check("[" + tag + "] disconnect flushed local cache", cache.stats().disconnectFlushes() >= 1L);
                        ctl.set("app:k1", "after-drop");
                        long recDeadline = System.currentTimeMillis() + 2500;
                        while (System.currentTimeMillis() < recDeadline && !cache.isTrackingActive()) {
                            Thread.sleep(15);
                        }
                        check("[" + tag + "] tracking reconnected cleanly", cache.isTrackingActive());
                        check("[" + tag + "] never returned stale before-drop after tracking drop",
                                "after-drop".equals(cache.get("app:k1")));

                        // MUST-FIX #1 regression: 200 invalidate/reload cycles on 1 key keep orderSize bounded <= maxEntries!
                        for (int ci = 0; ci < 200; ci++) {
                            cache.invalidate("app:k1");
                            check("[" + tag + "] reload in cycle", "after-drop".equals(cache.get("app:k1")));
                        }
                        check("[" + tag + "] orderSize stays bounded (got " + cache.orderSize() + ")",
                                cache.orderSize() <= 3);
                    }

                    // SHOULD-FIX #3 regression: concurrent invalidate / flush inside loader MUST NOT cache stale value!
                    @SuppressWarnings("unchecked")
                    ZettuceClientCache<String, String>[] holder = new ZettuceClientCache[1];
                    AtomicInteger mode = new AtomicInteger(0);
                    try (ZettuceClientCache<String, String> raceCache = ZettuceClientCache.create(
                            "127.0.0.1", port, tcpOpts, k -> k, k -> {
                                if (mode.get() == 1) {
                                    holder[0].invalidate(k);
                                } else if (mode.get() == 2) {
                                    holder[0].invalidateAll();
                                }
                                return "stale-val";
                            }, ZettuceClientCache.Config.builder().maxEntries(16).build())) {
                        holder[0] = raceCache;
                        mode.set(1);
                        check("[" + tag + "] race load returns loaded value", "stale-val".equals(raceCache.get("race:k")));
                        check("[" + tag + "] mid-load invalidate prevented stale insert", raceCache.size() == 0);
                        mode.set(2);
                        check("[" + tag + "] race load 2 returns loaded value", "stale-val".equals(raceCache.get("race:k")));
                        check("[" + tag + "] mid-load flush prevented stale insert", raceCache.size() == 0);
                    }

                    // Local TTL expiry + cacheNulls(true) + silent-peer heartbeat blackhole test
                    ctl.set("ttl:k", "t1");
                    ctl.del("null:k");
                    ZettuceClientCache.Config ttlCfg = ZettuceClientCache.Config.builder()
                            .ttl(Duration.ofMillis(70))
                            .cacheNulls(true)
                            .build();
                    try (ZettuceClientCache<String, String> ttlCache = ZettuceClientCache.forStrings(
                            pool, "127.0.0.1", port, tcpOpts, ttlCfg)) {
                        check("[" + tag + "] ttl miss loads t1", "t1".equals(ttlCache.get("ttl:k")));
                        check("[" + tag + "] ttl hit", ttlCache.stats().hits() == 0L && "t1".equals(ttlCache.get("ttl:k"))
                                && ttlCache.stats().hits() == 1L);
                        // cacheNulls(true) caches missing key locally until invalidated by SET!
                        check("[" + tag + "] null miss returns null", ttlCache.get("null:k") == null);
                        long hitsBeforeNull = ttlCache.stats().hits();
                        check("[" + tag + "] null hit returns cached null", ttlCache.get("null:k") == null);
                        check("[" + tag + "] null hit incremented hits", ttlCache.stats().hits() == hitsBeforeNull + 1L);
                        long invBeforeNullSet = ttlCache.stats().invalidations();
                        ctl.set("null:k", "now-present");
                        long nDeadline = System.currentTimeMillis() + 2000;
                        while (System.currentTimeMillis() < nDeadline
                                && ttlCache.stats().invalidations() == invBeforeNullSet) {
                            Thread.sleep(10);
                        }
                        check("[" + tag + "] null key invalidated and reloaded", "now-present".equals(ttlCache.get("null:k")));

                        Thread.sleep(110);
                        long missesBefore = ttlCache.stats().misses();
                        check("[" + tag + "] ttl expired triggers reload", "t1".equals(ttlCache.get("ttl:k")));
                        check("[" + tag + "] miss counter incremented after TTL expiry",
                                ttlCache.stats().misses() == missesBefore + 1L);
                    }

                    // MUST-FIX #1 regression: silent peer (delayed PING, NO FIN/RST) triggers heartbeat disconnect-flush!
                    ctl.set("hb:k", "v-hb1");
                    ZettuceClientCache.Config hbCfg = ZettuceClientCache.Config.builder()
                            .heartbeatInterval(Duration.ofMillis(60))
                            .heartbeatTimeout(Duration.ofMillis(80))
                            .reconnectDelay(Duration.ofMillis(40))
                            .build();
                    try (ZettuceClientCache<String, String> hbCache = ZettuceClientCache.forStrings(
                            pool, "127.0.0.1", port, tcpOpts, hbCfg)) {
                        check("[" + tag + "] hb warm", "v-hb1".equals(hbCache.get("hb:k")));
                        check("[" + tag + "] hb size == 1", hbCache.size() == 1);
                        ctl.execute("FAKE", "CLEAR_LOG");
                        // Let >=2 healthy heartbeat PING/PONG cycles pass: must NOT flush on healthy PONGs!
                        long healthyDeadline = System.currentTimeMillis() + 1500;
                        while (System.currentTimeMillis() < healthyDeadline
                                && ((Number) ctl.execute("FAKE", "COUNT", "PING")).longValue() < 2L) {
                            Thread.sleep(20);
                        }
                        check("[" + tag + "] healthy heartbeat sent >= 2 PINGs",
                                ((Number) ctl.execute("FAKE", "COUNT", "PING")).longValue() >= 2L);
                        check("[" + tag + "] healthy PONGs did not trigger disconnectFlush",
                                hbCache.stats().disconnectFlushes() == 0L && hbCache.isTrackingActive() && hbCache.size() == 1);
                        // Stall PING reply for 2s without closing the socket -> heartbeat must flush cache in < 1.5s!
                        ctl.execute("FAKE", "DELAY_REPLY", "2000", "PING", "1");
                        long hbDeadline = System.currentTimeMillis() + 2500;
                        while (System.currentTimeMillis() < hbDeadline && hbCache.stats().disconnectFlushes() == 0L) {
                            Thread.sleep(15);
                        }
                        check("[" + tag + "] silent peer detected by heartbeat & cache flushed",
                                hbCache.stats().disconnectFlushes() >= 1L);
                        ctl.execute("FAKE", "CLEAR_FAULTS");
                    }

                    // SHOULD-FIX #4 regression: Unix-socket pollPush honors short timeoutMs even when ioTimeout is 5s
                    if (forceJava) {
                        Path udsPath = Path.of("/tmp/zettuce-p4-uds-" + ProcessHandle.current().pid() + "-" + System.nanoTime() + ".sock");
                        Process udsSrv = startFakeRespServerUnix(udsPath);
                        try {
                            RdmaConnectionOptions udsOpts = RdmaConnectionOptions.builder()
                                    .transport(RdmaConnectionOptions.Transport.UNIX)
                                    .ioTimeout(Duration.ofSeconds(5))
                                    .build();
                            try (ValkeyRdmaConnection udsConn = ValkeyRdmaClient.create(udsPath.toString(), 0, udsOpts).connect()) {
                                long t0 = System.currentTimeMillis();
                                Object p = udsConn.pollPush(60);
                                long dt = System.currentTimeMillis() - t0;
                                check("[java-fallback] unix pollPush returned null on timeout", p == null);
                                check("[java-fallback] unix pollPush respected 60ms timeout (dt=" + dt + "ms)", dt < 1000);
                            }
                        } finally {
                            stopServer(udsSrv);
                            Files.deleteIfExists(udsPath);
                        }
                    }
                }
            }
        } finally {
            if (prevFallback == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prevFallback);
            }
            stopServer(srv);
        }
        System.out.println("  [PASS] testPhase4ObservabilityAndClientCache (LatencyHistogram, CommandListener, RESP3 ZettuceClientCache + disconnect-flush)");
    }

    private static void testPhase5CommandsAndCodecs() throws Exception {
        int[] portBox = new int[1];
        Process srv = startFakeRespServer(portBox);
        int port = portBox[0];
        String prevFallback = System.getProperty("zettuce.force.java.fallback");
        boolean[] modes = RdmaNative.isNativeAvailable() ? new boolean[] { false, true } : new boolean[] { true };
        try {
            for (boolean forceJava : modes) {
                if (forceJava) {
                    System.setProperty("zettuce.force.java.fallback", "true");
                } else {
                    System.clearProperty("zettuce.force.java.fallback");
                }
                String tag = forceJava ? "java-fallback" : "native-c";
                RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(3))
                        .build();

                try (ValkeyRdmaConnection c = ValkeyRdmaClient.create("127.0.0.1", port, opts).connect()) {
                    c.execute("FLUSHDB");

                    // 1. Extended Strings & Keys
                    check("[" + tag + "] setGet on missing returns null", c.setGet("p5:sg", "v1") == null);
                    check("[" + tag + "] setGet returns previous v1", "v1".equals(c.setGet("p5:sg", "v2")));
                    check("[" + tag + "] getEx sets EX", "v2".equals(c.getEx("p5:sg", 30L)));
                    check("[" + tag + "] pttl > 0", c.pttl("p5:sg") > 0L);
                    check("[" + tag + "] getExPersist clears TTL", "v2".equals(c.getExPersist("p5:sg")));
                    check("[" + tag + "] pttl == -1 after persist", c.pttl("p5:sg") == -1L);
                    check("[" + tag + "] pexpire sets ms TTL", c.pexpire("p5:sg", 20_000L));
                    check("[" + tag + "] persist clears TTL", c.persist("p5:sg"));
                    check("[" + tag + "] copy creates dst", c.copy("p5:sg", "p5:sg_copy", false));
                    check("[" + tag + "] copy without replace fails on existing", !c.copy("p5:sg", "p5:sg_copy", false));
                    check("[" + tag + "] copy with replace succeeds", c.copy("p5:sg", "p5:sg_copy", true));
                    check("[" + tag + "] getDel returns & deletes", "v2".equals(c.getDel("p5:sg")));
                    check("[" + tag + "] getDel deleted key", c.get("p5:sg") == null);
                    check("[" + tag + "] unlink removes copy", c.unlink("p5:sg_copy") == 1L);

                    // 2. Hashes, Scans & Hash Field Expiry
                    c.hset("p5:h", "f1", "a");
                    c.hset("p5:h", "f2", "b");
                    ValkeyRdmaConnection.HScanResult hsr = c.hscan("p5:h", "0", "f*", 10);
                    check("[" + tag + "] hscan cursor 0 & 2 fields", "0".equals(hsr.cursor()) && hsr.entries().size() == 2);
                    check("[" + tag + "] hexpire returns [1, -2]",
                            List.of(1L, -2L).equals(c.hexpire("p5:h", 60L, "f1", "missing")));
                    List<Long> httls = c.httl("p5:h", "f1", "f2", "missing");
                    check("[" + tag + "] httl values", httls.get(0) > 0L && httls.get(1) == -1L && httls.get(2) == -2L);

                    c.sadd("p5:s", "alpha", "apricot", "banana");
                    ValkeyRdmaConnection.ScanResult ssr = c.sscan("p5:s", "0", "a*", 10);
                    check("[" + tag + "] sscan matches 2", ssr.keys().size() == 2);

                    c.zadd("p5:z", 1.5, "m1");
                    c.zadd("p5:z", 2.5, "m2");
                    c.zadd("p5:z", Double.POSITIVE_INFINITY, "minf");
                    c.zadd("p5:z", Double.NEGATIVE_INFINITY, "mninf");
                    check("[" + tag + "] zscore finite", Double.valueOf(1.5).equals(c.zscore("p5:z", "m1")));
                    check("[" + tag + "] zscore +inf", Double.valueOf(Double.POSITIVE_INFINITY).equals(c.zscore("p5:z", "minf")));
                    check("[" + tag + "] zscore -inf", Double.valueOf(Double.NEGATIVE_INFINITY).equals(c.zscore("p5:z", "mninf")));
                    check("[" + tag + "] zscore missing member returns null", c.zscore("p5:z", "missing") == null);
                    check("[" + tag + "] zscore missing key returns null", c.zscore("p5:missing", "m1") == null);
                    c.zrem("p5:z", "minf", "mninf");
                    ValkeyRdmaConnection.ZScanResult zsr = c.zscan("p5:z", "0", "m*", 10);
                    check("[" + tag + "] zscan 2 entries", zsr.entries().size() == 2 && zsr.entries().get(0).score() == 1.5);
                    check("[" + tag + "] zrem == 1", c.zrem("p5:z", "m1") == 1L);

                    // 3. Geo
                    check("[" + tag + "] geoadd oslo", c.geoadd("p5:geo", 10.7522, 59.9139, "oslo") == 1L);
                    check("[" + tag + "] geoadd bergen", c.geoadd("p5:geo", 5.3221, 60.3913, "bergen") == 1L);
                    List<ValkeyRdmaConnection.GeoPoint> pos = c.geopos("p5:geo", "oslo", "missing");
                    check("[" + tag + "] geopos oslo + null", pos.size() == 2 && pos.get(0) != null
                            && Math.abs(pos.get(0).latitude() - 59.9139) < 0.01 && pos.get(1) == null);
                    Double distKm = c.geodist("p5:geo", "oslo", "bergen", ValkeyRdmaConnection.GeoUnit.KM);
                    check("[" + tag + "] geodist ~305km", distKm != null && distKm > 280.0 && distKm < 330.0);
                    List<String> near = c.geosearch("p5:geo", 10.75, 59.91, 50.0, ValkeyRdmaConnection.GeoUnit.KM);
                    check("[" + tag + "] geosearch finds oslo only", List.of("oslo").equals(near));

                    // 4. HyperLogLog
                    check("[" + tag + "] pfadd", c.pfadd("p5:hll1", "a", "b", "c"));
                    check("[" + tag + "] pfadd2", c.pfadd("p5:hll2", "c", "d"));
                    check("[" + tag + "] pfcount == 4", c.pfcount("p5:hll1", "p5:hll2") == 4L);
                    check("[" + tag + "] pfmerge OK", "OK".equals(c.pfmerge("p5:hll3", "p5:hll1", "p5:hll2")));
                    check("[" + tag + "] pfcount merged == 4", c.pfcount("p5:hll3") == 4L);

                    // 5. Bitmaps
                    check("[" + tag + "] setbit 7 returns false", !c.setbit("p5:b1", 7L, true));
                    check("[" + tag + "] getbit 7 is true", c.getbit("p5:b1", 7L));
                    check("[" + tag + "] bitcount == 1", c.bitcount("p5:b1") == 1L);
                    check("[" + tag + "] bitpos true == 7", c.bitpos("p5:b1", true) == 7L);
                    c.setbit("p5:b2", 6L, true);
                    check("[" + tag + "] bitop OR == 1 byte", c.bitop("OR", "p5:bor", "p5:b1", "p5:b2") == 1L);
                    check("[" + tag + "] bitcount OR == 2", c.bitcount("p5:bor") == 2L);

                    // 6. Functions & Scripting
                    String sha = c.scriptLoad("return KEYS[1]");
                    check("[" + tag + "] scriptLoad returns 40-char SHA1", sha != null && sha.length() == 40);
                    check("[" + tag + "] evalsha returns key", "k1".equals(c.evalsha(sha, List.of("k1"), List.of())));
                    String lib = c.functionLoad("#!lua name=mylib\nredis.register_function('echo', function(k,a) return a[1] end)", true);
                    check("[" + tag + "] functionLoad returns mylib", "mylib".equals(lib));
                    check("[" + tag + "] functionList non-empty", c.functionList() instanceof List<?> fl && !fl.isEmpty());
                    check("[" + tag + "] fcall returns arg", "hi".equals(c.fcall("echo", List.of(), List.of("hi"))));
                    check("[" + tag + "] fcallRo returns arg", "ro".equals(c.fcallRo("echo", List.of(), List.of("ro"))));
                    check("[" + tag + "] functionDelete OK", "OK".equals(c.functionDelete("mylib")));

                    // 7. Streams Consumer Groups
                    String sid = c.xadd("p5:stream", "*", Map.of("evt", "signup"));
                    check("[" + tag + "] xgroupCreate OK", "OK".equals(c.xgroupCreate("p5:stream", "grp1", "0", true)));
                    List<?> xrg = (List<?>) c.xreadgroup("grp1", "c1", "p5:stream", ">", 10);
                    check("[" + tag + "] xreadgroup returns stream entry with ID & fields",
                            xrg.size() == 1
                                    && xrg.get(0) instanceof List<?> s0 && "p5:stream".equals(s0.get(0))
                                    && s0.get(1) instanceof List<?> entries && entries.size() == 1
                                    && entries.get(0) instanceof List<?> e0 && sid.equals(e0.get(0))
                                    && List.of("evt", "signup").equals(e0.get(1)));
                    List<?> xpend = (List<?>) c.xpending("p5:stream", "grp1");
                    check("[" + tag + "] xpending count == 1 and min/max == sid",
                            xpend.size() >= 3 && ((Number) xpend.get(0)).longValue() == 1L
                                    && sid.equals(xpend.get(1)) && sid.equals(xpend.get(2)));
                    List<?> xclaim = (List<?>) c.xautoclaim("p5:stream", "grp1", "c2", 0L, "0-0", 10);
                    check("[" + tag + "] xautoclaim claims sid",
                            xclaim.size() >= 2 && xclaim.get(1) instanceof List<?> claimed && claimed.size() == 1
                                    && claimed.get(0) instanceof List<?> c0 && sid.equals(c0.get(0)));
                    check("[" + tag + "] xack == 1", c.xack("p5:stream", "grp1", sid) == 1L);

                    // 8. ACL
                    check("[" + tag + "] aclWhoami default", "default".equals(c.aclWhoami()));
                    check("[" + tag + "] aclList non-empty", !c.aclList().isEmpty());

                    // 9. CODEC-1: StringCodec, ByteArrayCodec, Utf8ByteBufferCodec, custom binary Integer codec
                    ZettuceTypedConnection<byte[], byte[]> binConn = c.withCodec(ZettuceCodec.byteArray());
                    byte[] bk = new byte[] { 'b', 0, '\r', '\n', 'k' };
                    byte[] bv = new byte[] { 0, 1, 2, (byte) 0xFF, '\r', '\n', 42 };
                    binConn.set(bk, bv);
                    check("[" + tag + "] ByteArrayCodec roundtrip", java.util.Arrays.equals(bv, binConn.get(bk)));

                    ZettuceTypedConnection<String, java.nio.ByteBuffer> bbConn = c.withCodec(ZettuceCodec.utf8ByteBuffer());
                    bbConn.set("p5:bb", java.nio.ByteBuffer.wrap(bv));
                    java.nio.ByteBuffer gotBb = bbConn.get("p5:bb");
                    byte[] gotArr = new byte[gotBb.remaining()];
                    gotBb.get(gotArr);
                    check("[" + tag + "] Utf8ByteBufferCodec roundtrip", java.util.Arrays.equals(bv, gotArr));
                }

                // Custom binary ZettuceCodec<String, Integer> with ZettuceTypedPool + ZettuceClientCache.forTyped()
                ZettuceCodec<String, Integer> intCodec = new ZettuceCodec<>() {
                    @Override
                    public byte[] encodeKey(String key) {
                        return key.getBytes(StandardCharsets.UTF_8);
                    }

                    @Override
                    public String decodeKey(byte[] bytes) {
                        return new String(bytes, StandardCharsets.UTF_8);
                    }

                    @Override
                    public byte[] encodeValue(Integer v) {
                        return java.nio.ByteBuffer.allocate(4).putInt(v).array();
                    }

                    @Override
                    public Integer decodeValue(byte[] bytes) {
                        return java.nio.ByteBuffer.wrap(bytes).getInt();
                    }
                };
                try (ValkeyRdmaPool rawPool = ValkeyRdmaClient.create("127.0.0.1", port, opts).createPool(4)) {
                    ZettuceTypedPool<String, Integer> intPool = rawPool.withCodec(intCodec);
                    intPool.set("typed:n1", 123456);
                    check("[" + tag + "] typed pool get == 123456", Integer.valueOf(123456).equals(intPool.get("typed:n1")));
                    intPool.mset(Map.of("typed:n2", 222, "typed:n3", 333));
                    check("[" + tag + "] typed pool mget", List.of(222, 333).equals(intPool.mget(List.of("typed:n2", "typed:n3"))));
                    intPool.hset("typed:h", "score", 999);
                    check("[" + tag + "] typed pool hget == 999", Integer.valueOf(999).equals(intPool.hget("typed:h", "score")));
                    check("[" + tag + "] typed pool hgetAll", Map.of("score", 999).equals(intPool.hgetAll("typed:h")));
                    intPool.execute(tc -> {
                        tc.lpush("typed:l", 10, 20);
                        tc.sadd("typed:s", 7, 8);
                        tc.zadd("typed:z", 1.5, 42);
                        tc.zadd("typed:z", Double.POSITIVE_INFINITY, 43);
                        tc.zadd("typed:z", Double.NEGATIVE_INFINITY, 41);
                        check("[" + tag + "] typed lrange", List.of(20, 10).equals(tc.lrange("typed:l", 0, -1)));
                        check("[" + tag + "] typed sismember", tc.sismember("typed:s", 7));
                        check("[" + tag + "] typed zrange", List.of(41, 42, 43).equals(tc.zrange("typed:z", 0, -1)));
                        check("[" + tag + "] typed zscore finite", Double.valueOf(1.5).equals(tc.zscore("typed:z", 42)));
                        check("[" + tag + "] typed zscore +inf", Double.valueOf(Double.POSITIVE_INFINITY).equals(tc.zscore("typed:z", 43)));
                        check("[" + tag + "] typed zscore -inf", Double.valueOf(Double.NEGATIVE_INFINITY).equals(tc.zscore("typed:z", 41)));
                        check("[" + tag + "] typed zscore missing returns null", tc.zscore("typed:z", 9999) == null);
                        boolean overflowRejected = false;
                        try {
                            tc.setEx("typed:ovf", Long.MAX_VALUE, 1);
                        } catch (IllegalArgumentException expected) {
                            overflowRejected = true;
                        }
                        check("[" + tag + "] typed setEx rejects overflow with IllegalArgumentException", overflowRejected);
                        return null;
                    });
                    try (ZettuceClientCache<String, Integer> typedCache = ZettuceClientCache.forTyped(
                            intPool, "127.0.0.1", port, opts,
                            ZettuceClientCache.Config.builder().prefixes("typed:").build())) {
                        check("[" + tag + "] typed cache miss loads 123456", Integer.valueOf(123456).equals(typedCache.get("typed:n1")));
                        check("[" + tag + "] typed cache hit returns 123456",
                                Integer.valueOf(123456).equals(typedCache.get("typed:n1")) && typedCache.stats().hits() == 1L);
                        // Verify server-side RESP3 invalidation reloads updated typed value
                        intPool.set("typed:n1", 654321);
                        long invDeadline = System.currentTimeMillis() + 2000;
                        while (System.currentTimeMillis() < invDeadline && typedCache.stats().invalidations() == 0L) {
                            Thread.sleep(10);
                        }
                        check("[" + tag + "] typed cache invalidated on server update",
                                typedCache.stats().invalidations() >= 1L
                                        && Integer.valueOf(654321).equals(typedCache.get("typed:n1")));
                    }

                    // MUST-FIX #1 regression: ByteBuffer cached values return independent read-only duplicates
                    ZettuceTypedPool<String, java.nio.ByteBuffer> bbPool = rawPool.withCodec(ZettuceCodec.utf8ByteBuffer());
                    byte[] bbPayload = new byte[] { 10, 20, 30, 40 };
                    bbPool.set("bbcache:k", java.nio.ByteBuffer.wrap(bbPayload));
                    try (ZettuceClientCache<String, java.nio.ByteBuffer> bbCache = ZettuceClientCache.forTyped(
                            bbPool, "127.0.0.1", port, opts,
                            ZettuceClientCache.Config.builder().prefixes("bbcache:").build())) {
                        java.nio.ByteBuffer first = bbCache.get("bbcache:k");
                        check("[" + tag + "] bbCache first read-only", first != null && first.isReadOnly());
                        byte[] out1 = new byte[first.remaining()];
                        first.get(out1);
                        check("[" + tag + "] bbCache first bytes match", java.util.Arrays.equals(bbPayload, out1));
                        check("[" + tag + "] bbCache first drained", first.remaining() == 0);
                        // Second call is a cache hit and MUST still see all 4 bytes unread
                        java.nio.ByteBuffer second = bbCache.get("bbcache:k");
                        check("[" + tag + "] bbCache hit count == 1", bbCache.stats().hits() == 1L);
                        check("[" + tag + "] bbCache second has full remaining", second != null && second.remaining() == bbPayload.length);
                        byte[] out2 = new byte[second.remaining()];
                        second.get(out2);
                        check("[" + tag + "] bbCache second bytes match", java.util.Arrays.equals(bbPayload, out2));
                    }

                    // MUST-FIX #1 (Round 2) & SHOULD-FIX #1 regression: ByteBuffer byte order + read-only consistency
                    // across miss, hit, and untracked-prefix bypass
                    try (ZettuceClientCache<String, java.nio.ByteBuffer> leCache = ZettuceClientCache.create(
                            "127.0.0.1", port, opts,
                            java.util.function.Function.identity(),
                            k -> java.nio.ByteBuffer.allocate(4)
                                    .order(java.nio.ByteOrder.LITTLE_ENDIAN)
                                    .putInt(0x11223344)
                                    .flip(),
                            ZettuceClientCache.Config.builder().prefixes("le:").build())) {
                        java.nio.ByteBuffer missBuf = leCache.get("le:k1");
                        check("[" + tag + "] leCache miss preserves LITTLE_ENDIAN & read-only",
                                missBuf != null && missBuf.isReadOnly()
                                        && missBuf.order() == java.nio.ByteOrder.LITTLE_ENDIAN
                                        && missBuf.getInt() == 0x11223344);
                        java.nio.ByteBuffer hitBuf = leCache.get("le:k1");
                        check("[" + tag + "] leCache hit preserves LITTLE_ENDIAN & read-only",
                                leCache.stats().hits() == 1L && hitBuf != null && hitBuf.isReadOnly()
                                        && hitBuf.order() == java.nio.ByteOrder.LITTLE_ENDIAN
                                        && hitBuf.getInt() == 0x11223344);
                        java.nio.ByteBuffer bypassBuf = leCache.get("untracked:k1");
                        check("[" + tag + "] leCache untracked bypass preserves LITTLE_ENDIAN & read-only",
                                bypassBuf != null && bypassBuf.isReadOnly()
                                        && bypassBuf.order() == java.nio.ByteOrder.LITTLE_ENDIAN
                                        && bypassBuf.getInt() == 0x11223344);
                    }

                    // MUST-FIX #2 regression: non-UTF-8 keys rejected by forTyped instead of colliding on U+FFFD
                    ZettuceTypedPool<byte[], byte[]> rawBinPool = rawPool.withCodec(ZettuceCodec.byteArray());
                    try (ZettuceClientCache<byte[], byte[]> binCache = ZettuceClientCache.forTyped(
                            rawBinPool, "127.0.0.1", port, opts,
                            ZettuceClientCache.Config.builder().prefixes("bin:").build())) {
                        boolean rejectedFe = false;
                        try {
                            binCache.get(new byte[] { (byte) 0xFE });
                        } catch (IllegalArgumentException expected) {
                            rejectedFe = true;
                        }
                        check("[" + tag + "] forTyped rejects non-UTF-8 key 0xFE", rejectedFe);
                        boolean rejectedFf = false;
                        try {
                            binCache.get(new byte[] { (byte) 0xFF });
                        } catch (IllegalArgumentException expected) {
                            rejectedFf = true;
                        }
                        check("[" + tag + "] forTyped rejects non-UTF-8 key 0xFF", rejectedFf);
                    }
                }
            }
        } finally {
            if (prevFallback == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prevFallback);
            }
            stopServer(srv);
        }
        System.out.println("  [PASS] testPhase5CommandsAndCodecs (Geo, HLL, Bitmaps, Functions, Streams, ACL, ZettuceCodec + TypedPool + TypedCache)");
    }

    private static void testServerOperationalErrorsAndFaultResilience() throws Exception {
        int[] portBox = new int[1];
        Process srv = startFakeRespServer(portBox);
        int port = portBox[0];

        Path certDir = Files.createTempDirectory("zettuce_java_operr_tls_");
        Path genScript = Path.of("tests/gen_test_certs.py");
        if (!Files.exists(genScript)) {
            genScript = Path.of("../tests/gen_test_certs.py");
        }
        Process genProc = new ProcessBuilder("python3", genScript.toAbsolutePath().toString(), certDir.toString())
                .redirectErrorStream(true).start();
        String genOut = new String(genProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        check("gen_test_certs.py exited 0: " + genOut, genProc.waitFor() == 0);
        String caCrt = certDir.resolve("ca.crt").toString();
        String srvCrt = certDir.resolve("server.crt").toString();
        String srvKey = certDir.resolve("server.key").toString();
        int[] tlsPortBox = new int[1];
        Process tlsSrv = startFakeRespServerTls(tlsPortBox, srvCrt, srvKey, null, null);
        int tlsPort = tlsPortBox[0];

        String prevFallback = System.getProperty("zettuce.force.java.fallback");
        boolean[] modes = RdmaNative.isNativeAvailable() ? new boolean[] { false, true } : new boolean[] { true };
        try {
            for (boolean forceJava : modes) {
                if (forceJava) {
                    System.setProperty("zettuce.force.java.fallback", "true");
                } else {
                    System.clearProperty("zettuce.force.java.fallback");
                }
                String tag = forceJava ? "java-fallback" : "native-c";
                RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();

                try (ValkeyRdmaConnection c = ValkeyRdmaClient.create("127.0.0.1", port, opts).connect();
                        ValkeyRdmaConnection ctl = ValkeyRdmaClient.create("127.0.0.1", port, opts).connect()) {
                    ctl.execute("FAKE", "RESET");

                    // 1. Operational server errors: OOM, MISCONF, BUSY, MAXCLIENTS, MASTERDOWN, CROSSSLOT
                    String[][] cases = new String[][] {
                        { "OOM command not allowed when used memory > 'maxmemory'.", "OOM" },
                        { "MISCONF Valkey is configured to save RDB snapshots, but cannot persist.", "MISCONF" },
                        { "BUSY Valkey is busy running a script.", "BUSY" },
                        { "ERR max number of clients reached", "max number of clients" },
                        { "MASTERDOWN Link with MASTER is down.", "MASTERDOWN" },
                        { "CROSSSLOT Keys in request don't hash to the same slot", "CROSSSLOT" },
                    };
                    for (String[] tc : cases) {
                        ctl.execute("FAKE", "REDIRECT", tc[0], "SET", "1");
                        long reconnectsBefore = c.metrics().reconnects();
                        boolean sawServerErr = false;
                        try {
                            c.set("operr:k", "v");
                        } catch (ValkeyCommandException expected) {
                            sawServerErr = expected.getMessage() != null && expected.getMessage().contains(tc[1]);
                        }
                        check("[" + tag + "] " + tc[1] + " surfaced as ValkeyCommandException", sawServerErr);
                        check("[" + tag + "] " + tc[1] + " did not disconnect or reconnect",
                                c.isOpen() && c.metrics().reconnects() == reconnectsBefore && "PONG".equals(c.ping()));
                    }

                    // 2. CLUSTERDOWN transient recovery and exhaustion on ValkeyRdmaClusterClient
                    ctl.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", Integer.toString(port));
                    ctl.set("cd:k", "recovered");
                    RdmaConnectionOptions clOpts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .ioTimeout(Duration.ofSeconds(2))
                            .maxRetries(4)
                            .retryBackoff(Duration.ofMillis(15))
                            .build();
                    try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, clOpts)) {
                        ctl.execute("FAKE", "REDIRECT", "CLUSTERDOWN The cluster is down", "GET", "2");
                        check("[" + tag + "] cluster recovered after transient CLUSTERDOWN",
                                "recovered".equals(cl.get("cd:k")));

                        ctl.execute("FAKE", "REDIRECT", "CLUSTERDOWN Hash slot not served", "GET", "20");
                        boolean failed = false;
                        try {
                            cl.get("cd:k");
                        } catch (RuntimeException expected) {
                            failed = true;
                        }
                        check("[" + tag + "] permanent CLUSTERDOWN fails cleanly", failed);
                        ctl.execute("FAKE", "CLEAR_FAULTS");
                    }

                    // 3. Interleaved unsolicited RESP3 invalidate push during pipelined batch on a data connection
                    RdmaConnectionOptions r3Opts = RdmaConnectionOptions.builder()
                            .transport(RdmaConnectionOptions.Transport.TCP)
                            .respVersion(3)
                            .ioTimeout(Duration.ofSeconds(2))
                            .build();
                    try (ValkeyRdmaConnection r3 = ValkeyRdmaClient.create("127.0.0.1", port, r3Opts).connect()) {
                        r3.execute("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "pushmix:");
                        ctl.set("pushmix:k1", "after-push");
                        Thread.sleep(30);
                        ValkeyRdmaBatch b = r3.batch();
                        b.ping();
                        b.get("pushmix:k1");
                        b.set("pushmix:k2", "v2");
                        List<Object> breps = b.execute();
                        check("[" + tag + "] pipelined batch survived interleaved RESP3 push: " + breps,
                                List.of("PONG", "after-push", "OK").equals(breps));
                    }
                }

                // 4. TLS mid-stream stall timeout + APPLY_AND_DROP retry safety (Native OpenSSL & pure-Java JSSE)
                TlsOptions tlsCfg = TlsOptions.builder()
                        .enabled(true)
                        .caCertFile(caCrt)
                        .verifyMode(TlsOptions.VerifyMode.FULL)
                        .build();
                RdmaConnectionOptions tlsFastOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .tls(tlsCfg)
                        .ioTimeout(Duration.ofMillis(180))
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.SAFE_ONLY)
                        .maxRetries(2)
                        .retryBackoff(Duration.ofMillis(10))
                        .build();
                RdmaConnectionOptions tlsCtlOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .tls(tlsCfg)
                        .ioTimeout(Duration.ofSeconds(2))
                        .build();
                try (ValkeyRdmaConnection tc = ValkeyRdmaClient.create("127.0.0.1", tlsPort, tlsFastOpts).connect();
                        ValkeyRdmaConnection tctl = ValkeyRdmaClient.create("127.0.0.1", tlsPort, tlsCtlOpts).connect()) {
                    tctl.execute("FAKE", "RESET");
                    tctl.set("tlsf:k", "v-tls");
                    tctl.execute("FAKE", "DELAY_REPLY", "1500", "GET", "5");
                    long t0 = System.currentTimeMillis();
                    boolean timedOut = false;
                    try {
                        tc.get("tlsf:k");
                    } catch (RdmaException expected) {
                        timedOut = true;
                    }
                    long dt = System.currentTimeMillis() - t0;
                    check("[" + tag + "] TLS delayed reply timed out (dt=" + dt + "ms)", timedOut && dt < 2000);
                    tctl.execute("FAKE", "CLEAR_FAULTS");
                    tc.reconnect();
                    check("[" + tag + "] TLS recovered after timeout + reconnect", "v-tls".equals(tc.get("tlsf:k")));

                    tctl.execute("FAKE", "APPLY_AND_DROP", "INCRBY", "1");
                    boolean writeFailed = false;
                    try {
                        tc.incrBy("tlsf:cnt", 5L);
                    } catch (RdmaException expected) {
                        writeFailed = true;
                    }
                    check("[" + tag + "] TLS APPLY_AND_DROP on INCRBY fails without duplicate retry",
                            writeFailed && "5".equals(tctl.get("tlsf:cnt")));
                }

                // 5. Generic execute/executeRaw read-only SAFE_ONLY classification + NONE/WATCH/MULTI/write guards
                RdmaConnectionOptions safeOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.SAFE_ONLY)
                        .build();
                RdmaConnectionOptions noneOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.NONE)
                        .build();
                try (ValkeyRdmaConnection cSafe = ValkeyRdmaClient.create("127.0.0.1", port, safeOpts).connect();
                        ValkeyRdmaConnection cNone = ValkeyRdmaClient.create("127.0.0.1", port, noneOpts).connect();
                        ValkeyRdmaConnection ctl2 = ValkeyRdmaClient.create("127.0.0.1", port, safeOpts).connect()) {
                    ctl2.execute("FAKE", "RESET");
                    ctl2.set("ro:k1", "v1");
                    ctl2.set("ro:k2", "v2");

                    // SAFE_ONLY retries read-only MGET via execute() and executeRaw()
                    ctl2.execute("FAKE", "DROP_NEXT", "MGET", "1");
                    check("[" + tag + "] execute(MGET) recovers under SAFE_ONLY",
                            List.of("v1", "v2").equals(cSafe.execute("MGET", "ro:k1", "ro:k2")));

                    ctl2.execute("FAKE", "DROP_NEXT", "MGET", "1");
                    @SuppressWarnings("unchecked")
                    List<Object> rawMget = (List<Object>) cSafe.executeRaw(
                            "MGET".getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                            "ro:k1".getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                            "ro:k2".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                    check("[" + tag + "] executeRaw(MGET) recovers under SAFE_ONLY",
                            rawMget != null && rawMget.size() == 2
                                    && "v1".equals(new String((byte[]) rawMget.get(0), java.nio.charset.StandardCharsets.UTF_8))
                                    && "v2".equals(new String((byte[]) rawMget.get(1), java.nio.charset.StandardCharsets.UTF_8)));

                    // NONE never retries MGET
                    ctl2.execute("FAKE", "DROP_NEXT", "MGET", "1");
                    boolean noneFailed = false;
                    try {
                        cNone.execute("MGET", "ro:k1", "ro:k2");
                    } catch (RdmaException expected) {
                        noneFailed = true;
                    }
                    check("[" + tag + "] execute(MGET) fails under NONE", noneFailed);

                    // WATCH / MULTI guards prevent retrying read-only MGET
                    cSafe.execute("WATCH", "ro:k1");
                    ctl2.execute("FAKE", "DROP_NEXT", "MGET", "1");
                    boolean watchFailed = false;
                    try {
                        cSafe.execute("MGET", "ro:k1", "ro:k2");
                    } catch (RdmaException expected) {
                        watchFailed = true;
                    }
                    check("[" + tag + "] execute(MGET) fails after WATCH drop", watchFailed);
                    cSafe.reconnect();

                    // Generic write execute("INCR", ...) with APPLY_AND_DROP applies strictly once
                    ctl2.execute("FAKE", "APPLY_AND_DROP", "INCR", "1");
                    boolean rawIncrFailed = false;
                    try {
                        cSafe.execute("INCR", "ro:cnt");
                    } catch (RdmaException expected) {
                        rawIncrFailed = true;
                    }
                    check("[" + tag + "] execute(INCR) APPLY_AND_DROP fails & applies exactly once",
                            rawIncrFailed && "1".equals(ctl2.get("ro:cnt")));
                }

                // 6. Cluster ReadFrom.REPLICA mid-flight drop preserves READONLY and never routes to master
                int[] repPortBox = new int[1];
                Process repSrv = startFakeRespServer(repPortBox);
                try {
                    int repPort = repPortBox[0];
                    try (ValkeyRdmaConnection mCtl = ValkeyRdmaClient.create("127.0.0.1", port, safeOpts).connect();
                            ValkeyRdmaConnection rCtl = ValkeyRdmaClient.create("127.0.0.1", repPort, safeOpts).connect()) {
                        mCtl.execute("FAKE", "RESET");
                        rCtl.execute("FAKE", "RESET");
                        mCtl.set("repdrop:k", "from-master");
                        rCtl.set("repdrop:k", "from-replica");
                        mCtl.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", String.valueOf(port));
                        mCtl.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", String.valueOf(repPort));
                        rCtl.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", String.valueOf(port));
                        rCtl.execute("FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", String.valueOf(repPort));
                        rCtl.execute("FAKE", "SET_REPLICA", "127.0.0.1", String.valueOf(port));

                        RdmaConnectionOptions repClusterOpts = RdmaConnectionOptions.builder()
                                .transport(RdmaConnectionOptions.Transport.TCP)
                                .ioTimeout(Duration.ofSeconds(2))
                                .readFrom(ReadFrom.REPLICA)
                                .retryPolicy(RdmaConnectionOptions.RetryPolicy.SAFE_ONLY)
                                .build();
                        try (ValkeyRdmaClusterClient rcl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, repClusterOpts)) {
                            check("[" + tag + "] strict REPLICA initial read hits replica",
                                    "from-replica".equals(rcl.get("repdrop:k")));
                            rCtl.execute("FAKE", "DROP_NEXT", "GET", "1");
                            check("[" + tag + "] strict REPLICA mid-flight drop keeps READONLY and stays on replica",
                                    "from-replica".equals(rcl.get("repdrop:k")));
                        }
                        mCtl.execute("FAKE", "RESET");
                    }
                } finally {
                    stopServer(repSrv);
                }
            }
        } finally {
            if (prevFallback == null) {
                System.clearProperty("zettuce.force.java.fallback");
            } else {
                System.setProperty("zettuce.force.java.fallback", prevFallback);
            }
            stopServer(srv);
            stopServer(tlsSrv);
            try (var walk = Files.walk(certDir)) {
                walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try { Files.deleteIfExists(p); } catch (Exception ignored) {}
                });
            }
        }
        System.out.println("  [PASS] testServerOperationalErrorsAndFaultResilience (OOM/MISCONF/BUSY/MAXCLIENTS/MASTERDOWN/CROSSSLOT, CLUSTERDOWN, RESP3 push-interleave, TLS stall/drop)");
    }

    private static void testOptimizationRegressions() throws Exception {
        int[] portBox = new int[1];
        Process srv = startFakeRespServer(portBox);
        try {
            int port = portBox[0];
            RdmaConnectionOptions opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .ioTimeout(Duration.ofSeconds(3))
                    .build();

            // 1. ValkeyRdmaBatch.getBytes / setBytes / executeBytes (binary NUL/0xFF, empty, nil, mixed)
            try (ValkeyRdmaConnection c = ValkeyRdmaClient.create("127.0.0.1", port, opts).connect()) {
                c.execute("FAKE", "RESET");
                byte[] binKey = new byte[] { 'b', 'k', 0, (byte) 0xFF, 1 };
                byte[] binVal = new byte[] { 0, 1, 2, (byte) 0xFE, (byte) 0xFF, 0, 'Z' };
                byte[] emptyKey = "opt:empty".getBytes(StandardCharsets.UTF_8);
                byte[] missKey = "opt:missing".getBytes(StandardCharsets.UTF_8);

                ValkeyRdmaBatch b = c.batch();
                b.setBytes(binKey, binVal);
                b.setBytes(emptyKey, new byte[0]);
                b.getBytes(binKey);
                b.getBytes(emptyKey);
                b.getBytes(missKey);
                b.ping();
                b.command("INCRBY", "opt:bctr", "7");
                List<Object> reps = b.executeBytes();
                check("executeBytes reply count == 7", reps.size() == 7);
                check("executeBytes setBytes OK", Arrays.equals("OK".getBytes(StandardCharsets.UTF_8), (byte[]) reps.get(0)));
                check("executeBytes binary round-trip exact", Arrays.equals(binVal, (byte[]) reps.get(2)));
                check("executeBytes empty value exact", reps.get(3) instanceof byte[] eb && eb.length == 0);
                check("executeBytes nil value == null", reps.get(4) == null);
                check("executeBytes ping == PONG bytes", Arrays.equals("PONG".getBytes(StandardCharsets.UTF_8), (byte[]) reps.get(5)));
                check("executeBytes incrBy == 7L", Long.valueOf(7L).equals(reps.get(6)));
            }

            // 2. ValkeyRdmaPool: idleTimeout=0, maxIdle < maxTotal, and abandoned batchDirty cleanup on release
            ValkeyRdmaClient client = ValkeyRdmaClient.create("127.0.0.1", port, opts);
            try (ValkeyRdmaPool pool = new ValkeyRdmaPool(client, 4, 2, Duration.ofSeconds(2), Duration.ZERO)) {
                ValkeyRdmaConnection c1 = pool.borrow();
                ValkeyRdmaConnection c2 = pool.borrow();
                ValkeyRdmaConnection c3 = pool.borrow();
                ValkeyRdmaConnection c4 = pool.borrow();
                // Leave an unexecuted batch on c1 to verify batchDirty triggers reset on release
                c1.batch().ping();
                check("pool active == 4", pool.metrics().active() == 4);
                pool.release(c1);
                pool.release(c2);
                pool.release(c3);
                pool.release(c4);
                ValkeyRdmaPool.PoolMetrics m = pool.metrics();
                check("pool idle capped at maxIdle=2 (got " + m.idle() + ")", m.idle() == 2);
                check("pool evicted == 2 (got " + m.evictedTotal() + ")", m.evictedTotal() == 2);
                check("pool active == 0", m.active() == 0);
                // Re-borrow & run PING to confirm abandoned batch was cleanly reset
                check("re-borrowed pooled conn clean after abandoned batch",
                        "PONG".equals(pool.execute(ValkeyRdmaConnection::ping)));
                check("pool idle still == 2 with idleTimeout=0", pool.metrics().idle() == 2);
            }

            // 3. ValkeyRdmaClusterClient fast paths, ValkeyCommandException, >64 KiB scratch fallback, >256 batch fallback
            try (ValkeyRdmaConnection ctl = client.connect()) {
                ctl.execute("FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", Integer.toString(port));
                try (ValkeyRdmaClusterClient cl = ValkeyRdmaClusterClient.connect("127.0.0.1", port, opts)) {
                    check("cluster fast set", "OK".equals(cl.set("opt:cl:k", "v1")));
                    check("cluster fast get", "v1".equals(cl.get("opt:cl:k")));
                    check("cluster fast set NX miss returns false", !cl.set("opt:cl:k", "v2", 5000L, RdmaEngineNative.SET_FLAG_NX));
                    check("cluster fast set XX hit returns true", cl.set("opt:cl:k", "v2", 5000L, RdmaEngineNative.SET_FLAG_XX));
                    check("cluster fast get updated", "v2".equals(cl.get("opt:cl:k")));
                    check("cluster fast del hit", cl.del("opt:cl:k") == 1L);
                    check("cluster fast del miss", cl.del("opt:cl:k") == 0L);
                    check("cluster fast incrBy", cl.incrBy("opt:cl:cnt", 42L) == 42L);
                    check("cluster fast incrBy neg", cl.incrBy("opt:cl:cnt", -2L) == 40L);

                    // Server error surfaced as ValkeyCommandException on fast clusterGet/Set/IncrBy
                    ctl.execute("FAKE", "REDIRECT", "WRONGTYPE Operation against a key holding the wrong kind of value", "GET", "1");
                    boolean sawWrongType = false;
                    try {
                        cl.get("opt:cl:cnt");
                    } catch (ValkeyCommandException expected) {
                        sawWrongType = expected.getMessage() != null && expected.getMessage().contains("WRONGTYPE");
                    }
                    check("cluster fast get surfaces ValkeyCommandException", sawWrongType);

                    // UTF-8 multibyte key/value
                    check("cluster utf8 set", "OK".equals(cl.set("opt:日本語:{🔥}", "héllo-🌍")));
                    check("cluster utf8 get", "héllo-🌍".equals(cl.get("opt:日本語:{🔥}")));

                    // > 64 KiB payload fallback (exceeds ClusterScratch SCRATCH_MAX_ARG_BYTES)
                    String bigVal = "X".repeat(80_000);
                    check("cluster >64KB set fallback", "OK".equals(cl.set("opt:cl:big", bigVal)));
                    check("cluster >64KB get fallback", bigVal.equals(cl.get("opt:cl:big")));
                    check("cluster >64KB execute fallback", bigVal.equals(cl.execute("opt:cl:big", "GET", "opt:cl:big")));

                    // > 256 commands batch fallback + large command inside batch
                    ValkeyRdmaClusterBatch cb = cl.batch();
                    cb.set("opt:cl:big2", bigVal);
                    cb.get("opt:cl:big2");
                    for (int i = 0; i < 298; i++) {
                        cb.get("opt:cl:cnt");
                    }
                    List<Object> breps = cb.execute();
                    check("cluster batch 300 replies (>256 fallback)", breps.size() == 300);
                    check("cluster batch >64KB command round-trip", bigVal.equals(breps.get(1)));
                    check("cluster batch tail reply == 40", "40".equals(breps.get(299)));

                    // Virtual thread uses confined arena (never ThreadLocal ClusterScratch) cleanly
                    AtomicInteger vtOk = new AtomicInteger();
                    Thread vt = Thread.ofVirtual().start(() -> {
                        if ("40".equals(cl.get("opt:cl:cnt")) && "OK".equals(cl.set("opt:cl:vt", "ok"))) {
                            vtOk.set(1);
                        }
                    });
                    vt.join();
                    check("cluster virtual-thread get/set succeeded cleanly", vtOk.get() == 1);
                }

                // 4. ValkeyRdmaConnection maybeInTx & connectedCached state transitions under drop
                RdmaConnectionOptions safeOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.SAFE_ONLY)
                        .maxRetries(2)
                        .retryBackoff(Duration.ofMillis(10))
                        .build();
                try (ValkeyRdmaConnection txConn = ValkeyRdmaClient.create("127.0.0.1", port, safeOpts).connect()) {
                    txConn.execute("MULTI");
                    ctl.execute("FAKE", "DROP_NEXT", "GET", "1");
                    boolean txDropped = false;
                    try {
                        txConn.get("opt:cl:cnt");
                    } catch (RdmaException expected) {
                        txDropped = true;
                    }
                    check("maybeInTx blocks silent retry on GET after execute(MULTI) + drop", txDropped);
                    boolean blockedReconnect = false;
                    try {
                        txConn.set("opt:after-tx-drop", "nope");
                    } catch (RdmaException expected) {
                        blockedReconnect = expected.getMessage() != null && expected.getMessage().contains("MULTI/WATCH");
                    }
                    check("maybeInTx blocks silent auto-reconnect after MULTI drop until explicit reconnect()",
                            blockedReconnect);
                }
                RdmaConnectionOptions noRetryOpts = RdmaConnectionOptions.builder()
                        .transport(RdmaConnectionOptions.Transport.TCP)
                        .ioTimeout(Duration.ofSeconds(2))
                        .retryPolicy(RdmaConnectionOptions.RetryPolicy.NONE)
                        .build();
                try (ValkeyRdmaConnection dropConn = ValkeyRdmaClient.create("127.0.0.1", port, noRetryOpts).connect()) {
                    ctl.execute("FAKE", "DROP_NEXT", "GET", "1");
                    boolean sawDrop = false;
                    try {
                        dropConn.get("opt:cl:cnt");
                    } catch (RdmaException expected) {
                        sawDrop = true;
                    }
                    check("failed GET under RetryPolicy.NONE surfaces drop", sawDrop);
                    check("connectedCached cleared after drop, next SET auto-reconnects cleanly",
                            "OK".equals(dropConn.set("opt:after-drop", "reconnected"))
                                    && "reconnected".equals(dropConn.get("opt:after-drop")));
                }
            }
        } finally {
            stopServer(srv);
        }
        System.out.println("  [PASS] testOptimizationRegressions (Batch raw bytes, Pool idleCount/maxIdle/batchDirty, Cluster scratch/VT/fallback, maybeInTx/connectedCached)");
    }

    private static void check(String name, boolean cond) {
        if (!cond) {
            throw new AssertionError("FAILED: " + name);
        }
    }

    private static Path findMockServer() {
        for (Path p : List.of(
                Path.of("zettuce-c", "build", "rdma_mock_valkey_server"),
                Path.of("..", "zettuce-c", "build", "rdma_mock_valkey_server"))) {
            if (Files.isExecutable(p)) {
                return p.toAbsolutePath();
            }
        }
        return null;
    }

    private static Process startServer(Path bin, String host, int port) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(bin.toString(), host, String.valueOf(port));
        pb.redirectErrorStream(true);
        Process p = pb.start();
        BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()));
        String line = r.readLine();
        check("mock server started (got: " + line + ")", line != null && line.contains("RDMA_VALKEY_SERVER_READY"));
        return p;
    }

    private static void stopServer(Process p) throws Exception {
        if (p != null) {
            p.destroy();
            if (!p.waitFor(3, TimeUnit.SECONDS)) {
                p.destroyForcibly();
            }
        }
    }

    private static String detectRdmaIp() {
        String skip = System.getenv("VALKEY_RDMA_SKIP");
        if (skip != null && !skip.isBlank() && !"0".equals(skip.trim())) {
            return null;
        }
        String env = System.getenv("VALKEY_RDMA_HOST");
        if (env != null && !env.isBlank()) {
            String trimmed = env.trim();
            if ("none".equalsIgnoreCase(trimmed) || "skip".equalsIgnoreCase(trimmed)) {
                return null;
            }
            return trimmed;
        }
        if (!Files.exists(Path.of("/dev/infiniband/rdma_cm"))) {
            return null;
        }
        Path ib = Path.of("/sys/class/infiniband");
        if (!Files.isDirectory(ib)) {
            return null;
        }
        try (var devs = Files.list(ib)) {
            for (Path dev : devs.sorted().toList()) {
                Path st = dev.resolve("ports/1/state");
                if (!Files.isRegularFile(st) || !Files.readString(st).trim().startsWith("4:")) {
                    continue;
                }
                Path ndevs = dev.resolve("ports/1/gid_attrs/ndevs");
                if (!Files.isDirectory(ndevs)) {
                    continue;
                }
                try (var gids = Files.list(ndevs)) {
                    for (Path g : gids.sorted().toList()) {
                        String iface = Files.readString(g).trim();
                        NetworkInterface nif = iface.isEmpty() ? null : NetworkInterface.getByName(iface);
                        if (nif == null) {
                            continue;
                        }
                        Enumeration<InetAddress> addrs = nif.getInetAddresses();
                        while (addrs.hasMoreElements()) {
                            InetAddress a = addrs.nextElement();
                            if (a instanceof Inet4Address) {
                                return a.getHostAddress();
                            }
                        }
                    }
                }
            }
        } catch (Exception ignored) {
            return null;
        }
        return null;
    }

}
