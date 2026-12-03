package ai.intellistream.zettuce;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight embedded RESP2/RESP3 TCP mock Valkey server for unit and concurrency tests.
 */
final class EmbeddedMockValkeyTcpServer implements AutoCloseable {

    private final ServerSocket serverSocket;

    private final ExecutorService workers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "mock-valkey-tcp");
        t.setDaemon(true);
        return t;
    });

    private final ConcurrentHashMap<String, byte[]> kv = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, AtomicLong> counters = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, ConcurrentHashMap<String, String>> hashes = new ConcurrentHashMap<>();

    private volatile boolean running = true;

    EmbeddedMockValkeyTcpServer() throws IOException {
        this.serverSocket = new ServerSocket(0, 128, InetAddress.getLoopbackAddress());
        Thread acceptThread = new Thread(this::acceptLoop, "mock-valkey-accept");
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = serverSocket.accept();
                client.setTcpNoDelay(true);
                workers.execute(() -> handleClient(client));
            } catch (IOException e) {
                if (running) {
                    return;
                }
            }
        }
    }

    private void handleClient(Socket sock) {
        try (sock) {
            BufferedInputStream in = new BufferedInputStream(sock.getInputStream(), 65536);
            BufferedOutputStream out = new BufferedOutputStream(sock.getOutputStream(), 65536);
            boolean inMulti = false;
            List<List<byte[]>> queued = new ArrayList<>();
            while (running) {
                List<byte[]> cmd = readCommand(in);
                if (cmd == null) {
                    return;
                }
                if (cmd.isEmpty()) {
                    continue;
                }
                String op = new String(cmd.get(0), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
                if ("MULTI".equals(op)) {
                    inMulti = true;
                    queued.clear();
                    writeSimple(out, "OK");
                } else if ("DISCARD".equals(op)) {
                    inMulti = false;
                    queued.clear();
                    writeSimple(out, "OK");
                } else if ("EXEC".equals(op)) {
                    inMulti = false;
                    out.write(("*" + queued.size() + "\r\n").getBytes(StandardCharsets.US_ASCII));
                    for (List<byte[]> q : queued) {
                        executeOne(q, out);
                    }
                    queued.clear();
                } else if (inMulti) {
                    queued.add(cmd);
                    writeSimple(out, "QUEUED");
                } else {
                    executeOne(cmd, out);
                }
                out.flush();
            }
        } catch (IOException ignored) {
        }
    }

    private void executeOne(List<byte[]> cmd, BufferedOutputStream out) throws IOException {
        String op = new String(cmd.get(0), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
        switch (op) {
            case "PING" -> writeSimple(out, cmd.size() > 1 ? str(cmd.get(1)) : "PONG");
            case "ECHO" -> writeBulk(out, cmd.size() > 1 ? cmd.get(1) : new byte[0]);
            case "AUTH", "SELECT", "CLIENT" -> writeSimple(out, "OK");
            case "HELLO" -> {
                out.write("%1\r\n+proto\r\n:3\r\n".getBytes(StandardCharsets.US_ASCII));
            }
            case "SET" -> {
                String k = keyOf(cmd.get(1));
                byte[] v = cmd.get(2);
                boolean nx = false;
                boolean xx = false;
                for (int i = 3; i < cmd.size(); i++) {
                    String opt = str(cmd.get(i)).toUpperCase(Locale.ROOT);
                    if ("NX".equals(opt)) {
                        nx = true;
                    } else if ("XX".equals(opt)) {
                        xx = true;
                    }
                }
                if (nx) {
                    byte[] prev = kv.putIfAbsent(k, v);
                    if (prev == null) {
                        writeSimple(out, "OK");
                    } else {
                        writeNullBulk(out);
                    }
                } else if (xx) {
                    if (kv.containsKey(k)) {
                        kv.put(k, v);
                        writeSimple(out, "OK");
                    } else {
                        writeNullBulk(out);
                    }
                } else {
                    kv.put(k, v);
                    writeSimple(out, "OK");
                }
            }
            case "GET" -> {
                byte[] val = kv.get(keyOf(cmd.get(1)));
                if (val == null) {
                    writeNullBulk(out);
                } else {
                    writeBulk(out, val);
                }
            }
            case "DEL" -> {
                long removed = 0;
                for (int i = 1; i < cmd.size(); i++) {
                    String k = keyOf(cmd.get(i));
                    if (kv.remove(k) != null || counters.remove(k) != null || hashes.remove(k) != null) {
                        removed++;
                    }
                }
                writeInt(out, removed);
            }
            case "INCR", "DECR", "INCRBY" -> {
                String k = keyOf(cmd.get(1));
                long delta = "INCR".equals(op) ? 1L : ("DECR".equals(op) ? -1L : Long.parseLong(str(cmd.get(2))));
                long v = counters.computeIfAbsent(k, ignored -> new AtomicLong(0)).addAndGet(delta);
                kv.put(k, Long.toString(v).getBytes(StandardCharsets.US_ASCII));
                writeInt(out, v);
            }
            case "MSET" -> {
                for (int i = 1; i + 1 < cmd.size(); i += 2) {
                    kv.put(keyOf(cmd.get(i)), cmd.get(i + 1));
                }
                writeSimple(out, "OK");
            }
            case "MGET" -> {
                out.write(("*" + (cmd.size() - 1) + "\r\n").getBytes(StandardCharsets.US_ASCII));
                for (int i = 1; i < cmd.size(); i++) {
                    byte[] v = kv.get(keyOf(cmd.get(i)));
                    if (v == null) {
                        writeNullBulk(out);
                    } else {
                        writeBulk(out, v);
                    }
                }
            }
            case "HSET" -> {
                String k = keyOf(cmd.get(1));
                String f = str(cmd.get(2));
                String v = str(cmd.get(3));
                String prev = hashes.computeIfAbsent(k, ignored -> new ConcurrentHashMap<>()).put(f, v);
                writeInt(out, prev == null ? 1 : 0);
            }
            case "HGET" -> {
                ConcurrentHashMap<String, String> h = hashes.get(keyOf(cmd.get(1)));
                String v = h == null ? null : h.get(str(cmd.get(2)));
                if (v == null) {
                    writeNullBulk(out);
                } else {
                    writeBulk(out, v.getBytes(StandardCharsets.UTF_8));
                }
            }
            case "HGETALL" -> {
                ConcurrentHashMap<String, String> h = hashes.get(keyOf(cmd.get(1)));
                if (h == null || h.isEmpty()) {
                    out.write("*0\r\n".getBytes(StandardCharsets.US_ASCII));
                } else {
                    out.write(("*" + (h.size() * 2) + "\r\n").getBytes(StandardCharsets.US_ASCII));
                    for (Map.Entry<String, String> e : h.entrySet()) {
                        writeBulk(out, e.getKey().getBytes(StandardCharsets.UTF_8));
                        writeBulk(out, e.getValue().getBytes(StandardCharsets.UTF_8));
                    }
                }
            }
            default -> out.write(("-ERR unknown command '" + op + "'\r\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    private static String keyOf(byte[] raw) {
        return Base64.getEncoder().encodeToString(raw);
    }

    private static String str(byte[] raw) {
        return new String(raw, StandardCharsets.UTF_8);
    }

    private static void writeSimple(BufferedOutputStream out, String s) throws IOException {
        out.write('+');
        out.write(s.getBytes(StandardCharsets.UTF_8));
        out.write('\r');
        out.write('\n');
    }

    private static void writeInt(BufferedOutputStream out, long n) throws IOException {
        out.write((":" + n + "\r\n").getBytes(StandardCharsets.US_ASCII));
    }

    private static void writeNullBulk(BufferedOutputStream out) throws IOException {
        out.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
    }

    private static void writeBulk(BufferedOutputStream out, byte[] data) throws IOException {
        out.write(("$" + data.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write(data);
        out.write('\r');
        out.write('\n');
    }

    private static List<byte[]> readCommand(BufferedInputStream in) throws IOException {
        int b = in.read();
        if (b < 0) {
            return null;
        }
        if (b != '*') {
            throw new IOException("Expected RESP array, got: " + b);
        }
        int argc = Integer.parseInt(readLine(in));
        List<byte[]> args = new ArrayList<>(argc);
        for (int i = 0; i < argc; i++) {
            int p = in.read();
            if (p != '$') {
                throw new IOException("Expected bulk string, got: " + p);
            }
            int len = Integer.parseInt(readLine(in));
            byte[] buf = new byte[len];
            int off = 0;
            while (off < len) {
                int n = in.read(buf, off, len - off);
                if (n < 0) {
                    throw new EOFException();
                }
                off += n;
            }
            if (in.read() != '\r' || in.read() != '\n') {
                throw new IOException("Expected CRLF");
            }
            args.add(buf);
        }
        return args;
    }

    private static String readLine(BufferedInputStream in) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(16);
        for (;;) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException();
            }
            if (b == '\r') {
                if (in.read() != '\n') {
                    throw new IOException("Malformed CRLF");
                }
                return baos.toString(StandardCharsets.US_ASCII);
            }
            baos.write(b);
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        workers.shutdownNow();
    }

}
