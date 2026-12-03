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
        System.out.println("=== Zettuce-Java Accuracy & Chaos Test Suite ===");
        testCrc16Exhaustive();

        try (EmbeddedMockValkeyTcpServer tcpServer = new EmbeddedMockValkeyTcpServer()) {
            testTcpAndAutoMode(tcpServer.port());
            testPureJavaTcpFallback(tcpServer.port());
            testPoolAsyncCommandsOnBlockingExecutor(tcpServer.port());
        }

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
        System.out.println("  [PASS] testCrc16Exhaustive (all 16,384 slots + pure-Java parity covered)");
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
