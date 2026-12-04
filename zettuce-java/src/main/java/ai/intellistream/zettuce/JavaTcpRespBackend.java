package ai.intellistream.zettuce;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Pure-Java zero-dependency TCP and Unix-domain-socket RESP2/RESP3 fallback backend.
 * <p>
 * Used automatically by {@link ValkeyRdmaConnection} when the native {@code libvalkey_rdma_ffm.so} library is unavailable
 * (for example, on macOS/Windows developer workstations or Linux hosts with older glibc) and the requested transport allows
 * TCP or Unix sockets ({@link RdmaConnectionOptions.Transport#TCP}, {@link RdmaConnectionOptions.Transport#AUTO}, or
 * {@link RdmaConnectionOptions.Transport#UNIX}).
 */
final class JavaTcpRespBackend implements AutoCloseable {

    private static final byte[] CRLF = new byte[] { '\r', '\n' };

    private final String host;

    private final int port;

    private final RdmaConnectionOptions options;

    private final boolean isUnix;

    private final RdmaConnectionOptions.Transport activeTransport;

    private volatile Socket tcpSocket;

    private volatile SocketChannel unixChannel;

    private BufferedInputStream in;

    private BufferedOutputStream out;

    private final ByteArrayOutputStream batchBuffer = new ByteArrayOutputStream(1024);

    private final List<String> batchCommands = new ArrayList<>();

    private int batchCount;

    private volatile boolean open;

    private volatile boolean closed;

    private volatile boolean inTransaction;

    private volatile boolean hasWatch;

    private volatile boolean isSubscribed;

    private volatile boolean sessionChanged;

    private long txBytes;

    private long rxBytes;

    private long txOps;

    private long commandsTotal;

    private long commandsFailed;

    private long reconnects;

    private long retries;

    JavaTcpRespBackend(String host, int port, RdmaConnectionOptions options) {
        this.host = host;
        this.options = options;
        this.isUnix = options.getTransport() == RdmaConnectionOptions.Transport.UNIX || host.startsWith("/")
                || host.startsWith("unix://");
        if (options.getTransport() == RdmaConnectionOptions.Transport.RDMA && !this.isUnix) {
            throw new RdmaException("RDMA transport requires native libvalkey_rdma_ffm.so on Linux",
                    RdmaNative.nativeUnavailabilityCause());
        }
        if (this.isUnix) {
            this.port = 0;
            this.activeTransport = RdmaConnectionOptions.Transport.UNIX;
        } else {
            int resolved = port;
            if (options.getTransport() == RdmaConnectionOptions.Transport.AUTO && options.getTcpFallbackPort() > 0) {
                resolved = options.getTcpFallbackPort();
            }
            this.port = resolved;
            this.activeTransport = RdmaConnectionOptions.Transport.TCP;
        }
        openTransport();
    }

    private void openTransport() {
        closeTransportOnly();
        try {
            if (isUnix) {
                String path = host.startsWith("unix://") ? host.substring("unix://".length()) : host;
                SocketChannel ch = SocketChannel.open(UnixDomainSocketAddress.of(Path.of(path)));
                ch.configureBlocking(true);
                this.unixChannel = ch;
                if (closed) {
                    closeTransportOnly();
                    throw new RdmaException("ValkeyRdmaConnection is closed");
                }
                this.in = new BufferedInputStream(Channels.newInputStream(ch), 65536);
                this.out = new BufferedOutputStream(Channels.newOutputStream(ch), 65536);
            } else {
                Socket sock = new Socket();
                sock.setTcpNoDelay(true);
                sock.setKeepAlive(true);
                int ioMs = (int) Math.min(Integer.MAX_VALUE, Math.max(0L, options.getIoTimeout().toMillis()));
                if (ioMs > 0) {
                    sock.setSoTimeout(ioMs);
                }
                if (options.getSourceAddress() != null && !options.getSourceAddress().isEmpty()) {
                    sock.bind(new InetSocketAddress(options.getSourceAddress(), 0));
                }
                int connMs = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, options.getConnectTimeout().toMillis()));
                sock.connect(new InetSocketAddress(host, port), connMs);
                this.tcpSocket = sock;
                if (closed) {
                    closeTransportOnly();
                    throw new RdmaException("ValkeyRdmaConnection is closed");
                }
                this.in = new BufferedInputStream(sock.getInputStream(), 65536);
                this.out = new BufferedOutputStream(sock.getOutputStream(), 65536);
            }
            this.open = true;
            this.inTransaction = false;
        } catch (IOException e) {
            closeTransportOnly();
            throw new RdmaException("Pure-Java fallback connect failed (" + host + (isUnix ? "" : ":" + port) + "): "
                    + e.getMessage(), e);
        }
    }

    boolean isOpen() {
        return !closed && open;
    }

    RdmaConnectionOptions.Transport activeTransport() {
        return activeTransport;
    }

    boolean inTransaction() {
        return !closed && inTransaction;
    }

    boolean hasWatch() {
        return !closed && hasWatch;
    }

    boolean isSubscribed() {
        return !closed && isSubscribed;
    }

    boolean sessionChanged() {
        return !closed && (sessionChanged || inTransaction || hasWatch || isSubscribed);
    }

    void clearSessionChanged() {
        sessionChanged = false;
    }

    void clearTxState() {
        inTransaction = false;
        hasWatch = false;
    }

    ValkeyRdmaConnection.Metrics metrics() {
        return new ValkeyRdmaConnection.Metrics(txBytes, rxBytes, txOps, 0L, 0L, commandsTotal, commandsFailed, reconnects,
                retries, activeTransport);
    }

    void reconnect() {
        if (closed) {
            throw new RdmaException("ValkeyRdmaConnection is closed");
        }
        inTransaction = false;
        hasWatch = false;
        isSubscribed = false;
        openTransport();
        reconnects++;
        replaySession();
        sessionChanged = false;
    }

    private void replaySession() {
        if (options.getPassword() != null && !options.getPassword().isEmpty()) {
            if (options.getUsername() != null && !options.getUsername().isEmpty()) {
                executeInternal(false, false, toUtf8("AUTH", options.getUsername(), options.getPassword()));
            } else {
                executeInternal(false, false, toUtf8("AUTH", options.getPassword()));
            }
        }
        if (options.getRespVersion() == 3) {
            executeInternal(false, false, toUtf8("HELLO", "3"));
        }
        if (options.getDatabase() > 0) {
            executeInternal(false, false, toUtf8("SELECT", Integer.toString(options.getDatabase())));
        }
        if (options.getClientName() != null && !options.getClientName().isEmpty()) {
            executeInternal(false, false, toUtf8("CLIENT", "SETNAME", options.getClientName()));
        }
    }

    Object executeStrings(boolean allowRetry, boolean idempotent, String... args) {
        return executeBytes(allowRetry, idempotent, false, toUtf8(args));
    }

    Object executeBytes(boolean allowRetry, boolean idempotent, boolean raw, byte[]... args) {
        if (closed) {
            throw new RdmaException("ValkeyRdmaConnection is closed");
        }
        String cmdUpper = args.length > 0 && args[0] != null
                ? new String(args[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT)
                : "";
        if (!open) {
            if (inTransaction || hasWatch) {
                if ("EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper)) {
                    clearTxState();
                    throw new RdmaException("Connection dropped during MULTI/WATCH transaction; transaction aborted");
                }
                throw new RdmaException(
                        "Connection dropped during MULTI/WATCH transaction; send EXEC, DISCARD, or call reconnect()");
            }
            if (allowRetry) {
                reconnect();
            } else {
                throw new RdmaException("ValkeyRdmaConnection is disconnected");
            }
        }
        boolean wasInTx = inTransaction || hasWatch;
        boolean isTxEnd = "EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper);
        try {
            return executeInternal(raw, true, args);
        } catch (RdmaException e) {
            if (allowRetry && !wasInTx && !isTxEnd && canRetry(idempotent) && !open) {
                retries++;
                reconnect();
                return executeInternal(raw, true, args);
            }
            throw e;
        }
    }

    private boolean canRetry(boolean idempotent) {
        if (inTransaction || hasWatch) {
            return false;
        }
        return switch (options.getRetryPolicy()) {
            case NONE -> false;
            case SAFE_ONLY -> idempotent;
            case ALWAYS -> true;
        };
    }

    private Object executeInternal(boolean raw, boolean trackStats, byte[]... args) {
        String cmdUpper = args.length > 0 ? new String(args[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT) : "";
        String subUpper = args.length > 1 && args[1] != null
                ? new String(args[1], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT)
                : "";
        if (trackStats) {
            commandsTotal++;
        }
        try {
            writeCommand(out, args);
            out.flush();
            txOps++;
            Object reply = readReply(raw);
            applyTxStateTransition(cmdUpper, subUpper, false, reply);
            return reply;
        } catch (ValkeyCommandException e) {
            applyTxStateTransition(cmdUpper, subUpper, true, null);
            if (trackStats) {
                commandsFailed++;
            }
            throw e;
        } catch (IOException e) {
            if (trackStats) {
                commandsFailed++;
            }
            /*
             * Preserve inTransaction / hasWatch across the drop so canRetry()
             * and subsequent commands refuse to auto-reconnect into a broken
             * transaction (RT-3 / D2).
             */
            open = false;
            if ("EXEC".equals(cmdUpper) || "DISCARD".equals(cmdUpper)) {
                clearTxState();
            }
            closeTransportOnly();
            throw new RdmaException("I/O error on fallback transport: " + e.getMessage(), e);
        }
    }

    private void applyTxStateTransition(String cmdUpper, String subUpper, boolean isError, Object reply) {
        if ("EXEC".equals(cmdUpper)) {
            if (inTransaction) {
                hasWatch = false;
            }
            inTransaction = false;
            return;
        }
        if (isError) {
            return;
        }
        if ("MULTI".equals(cmdUpper)) {
            inTransaction = true;
        } else if ("DISCARD".equals(cmdUpper)) {
            inTransaction = false;
            hasWatch = false;
        } else if ("WATCH".equals(cmdUpper)) {
            hasWatch = true;
        } else if ("UNWATCH".equals(cmdUpper)) {
            hasWatch = false;
        } else if ("RESET".equals(cmdUpper)) {
            inTransaction = false;
            hasWatch = false;
            isSubscribed = false;
            sessionChanged = true;
        } else if ("SELECT".equals(cmdUpper) || "AUTH".equals(cmdUpper) || "HELLO".equals(cmdUpper)) {
            sessionChanged = true;
        } else if ("CLIENT".equals(cmdUpper) && "SETNAME".equals(subUpper)) {
            sessionChanged = true;
        } else if ("SUBSCRIBE".equals(cmdUpper) || "PSUBSCRIBE".equals(cmdUpper) || "SSUBSCRIBE".equals(cmdUpper)) {
            isSubscribed = true;
            sessionChanged = true;
        } else if ("UNSUBSCRIBE".equals(cmdUpper) || "PUNSUBSCRIBE".equals(cmdUpper) || "SUNSUBSCRIBE".equals(cmdUpper)) {
            sessionChanged = true;
            if (reply instanceof List<?> list && list.size() >= 3 && list.get(2) instanceof Number n && n.longValue() == 0L) {
                isSubscribed = false;
            }
        }
    }

    void batchReset() {
        batchBuffer.reset();
        batchCommands.clear();
        batchCount = 0;
    }

    void batchAdd(String... args) {
        try {
            writeCommandToBuffer(batchBuffer, toUtf8(args));
            String c0 = args.length > 0 && args[0] != null ? args[0].toUpperCase(Locale.ROOT) : "";
            String c1 = args.length > 1 && args[1] != null ? args[1].toUpperCase(Locale.ROOT) : "";
            batchCommands.add("CLIENT".equals(c0) ? (c0 + " " + c1) : c0);
            batchCount++;
        } catch (IOException e) {
            throw new RdmaException("Failed to encode batch command", e);
        }
    }

    List<Object> batchExec(boolean discard) {
        if (closed || !open) {
            throw new RdmaException("ValkeyRdmaConnection is not connected");
        }
        int n = batchCount;
        byte[] payload = batchBuffer.toByteArray();
        List<String> cmds = new ArrayList<>(batchCommands);
        batchBuffer.reset();
        batchCommands.clear();
        batchCount = 0;
        if (n == 0) {
            return List.of();
        }
        commandsTotal += n;
        int readIdx = 0;
        try {
            out.write(payload);
            out.flush();
            txBytes += payload.length;
            txOps++;
            List<Object> results = discard ? null : new ArrayList<>(n);
            for (readIdx = 0; readIdx < n; readIdx++) {
                Object r = readReplyAllowError();
                if (readIdx < cmds.size()) {
                    String tag = cmds.get(readIdx);
                    int sp = tag.indexOf(' ');
                    String c0 = sp >= 0 ? tag.substring(0, sp) : tag;
                    String c1 = sp >= 0 ? tag.substring(sp + 1) : "";
                    applyTxStateTransition(c0, c1, r instanceof ValkeyCommandException, r);
                }
                if (!discard) {
                    results.add(r);
                }
            }
            return discard ? List.of() : results;
        } catch (IOException e) {
            commandsFailed += n;
            open = false;
            for (int j = readIdx; j < cmds.size(); j++) {
                String c = cmds.get(j);
                if ("EXEC".equals(c) || "DISCARD".equals(c)) {
                    clearTxState();
                    break;
                }
            }
            closeTransportOnly();
            throw new RdmaException("Batch execution failed: " + e.getMessage(), e);
        }
    }

    int batchExecAndDiscard() {
        int n = batchCount;
        batchExec(true);
        return n;
    }

    int pingBurst(int count, boolean allowRetry) {
        if (count <= 0) {
            return 0;
        }
        batchReset();
        for (int i = 0; i < count; i++) {
            batchAdd("PING");
        }
        try {
            batchExec(true);
            return count;
        } catch (RdmaException e) {
            if (allowRetry && canRetry(true) && !open) {
                retries++;
                reconnect();
                batchReset();
                for (int i = 0; i < count; i++) {
                    batchAdd("PING");
                }
                batchExec(true);
                return count;
            }
            throw e;
        }
    }

    private void writeCommand(OutputStream dst, byte[]... args) throws IOException {
        byte[] header = ("*" + args.length + "\r\n").getBytes(StandardCharsets.US_ASCII);
        dst.write(header);
        long written = header.length;
        for (byte[] arg : args) {
            byte[] lenHdr = ("$" + arg.length + "\r\n").getBytes(StandardCharsets.US_ASCII);
            dst.write(lenHdr);
            if (arg.length > 0) {
                dst.write(arg);
            }
            dst.write(CRLF);
            written += lenHdr.length + arg.length + 2L;
        }
        txBytes += written;
    }

    private static void writeCommandToBuffer(ByteArrayOutputStream dst, byte[]... args) throws IOException {
        dst.write(("*" + args.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (byte[] arg : args) {
            dst.write(("$" + arg.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            if (arg.length > 0) {
                dst.write(arg);
            }
            dst.write(CRLF);
        }
    }

    private Object readReply(boolean raw) throws IOException {
        for (;;) {
            int prefix = readByte();
            if (prefix == '>') {
                // Skip unsolicited RESP3 push frame and wait for the actual command reply
                readArray(raw);
                continue;
            }
            return parseByPrefix(prefix, raw, true);
        }
    }

    private Object readReplyAllowError() throws IOException {
        for (;;) {
            int prefix = readByte();
            if (prefix == '>') {
                readArray(false);
                continue;
            }
            return parseByPrefix(prefix, false, false);
        }
    }

    private Object parseByPrefix(int prefix, boolean raw, boolean throwOnError) throws IOException {
        return switch (prefix) {
            case '+' -> {
                byte[] line = readLineBytes();
                yield raw ? line : new String(line, StandardCharsets.UTF_8);
            }
            case '-' -> {
                String msg = new String(readLineBytes(), StandardCharsets.UTF_8);
                if (throwOnError) {
                    throw new ValkeyCommandException(msg);
                }
                yield new ValkeyCommandException(msg);
            }
            case ':' -> Long.parseLong(new String(readLineBytes(), StandardCharsets.US_ASCII));
            case '$' -> readBulk(raw);
            case '!' -> {
                byte[] errBytes = (byte[]) readBulk(true);
                String msg = errBytes == null ? "" : new String(errBytes, StandardCharsets.UTF_8);
                if (throwOnError) {
                    throw new ValkeyCommandException(msg);
                }
                yield new ValkeyCommandException(msg);
            }
            case '=' -> {
                byte[] verb = (byte[]) readBulk(true);
                if (verb == null) {
                    yield null;
                }
                int start = verb.length >= 4 && verb[3] == ':' ? 4 : 0;
                if (raw) {
                    byte[] sliced = new byte[verb.length - start];
                    System.arraycopy(verb, start, sliced, 0, sliced.length);
                    yield sliced;
                }
                yield new String(verb, start, verb.length - start, StandardCharsets.UTF_8);
            }
            case '(' -> new String(readLineBytes(), StandardCharsets.US_ASCII);
            case '_' -> {
                readLineBytes();
                yield null;
            }
            case '#' -> {
                String s = new String(readLineBytes(), StandardCharsets.US_ASCII);
                yield "t".equals(s);
            }
            case ',' -> {
                String s = new String(readLineBytes(), StandardCharsets.US_ASCII);
                if ("inf".equalsIgnoreCase(s)) {
                    yield Double.POSITIVE_INFINITY;
                }
                if ("-inf".equalsIgnoreCase(s)) {
                    yield Double.NEGATIVE_INFINITY;
                }
                if ("nan".equalsIgnoreCase(s)) {
                    yield Double.NaN;
                }
                yield Double.parseDouble(s);
            }
            case '*', '~' -> readArray(raw);
            case '%' -> readMap(raw);
            default -> throw new IOException("Unexpected RESP prefix byte: " + prefix);
        };
    }

    private Object readBulk(boolean raw) throws IOException {
        int len = Integer.parseInt(new String(readLineBytes(), StandardCharsets.US_ASCII));
        if (len < 0) {
            return null;
        }
        byte[] data = readExact(len);
        expectCrlf();
        return raw ? data : new String(data, StandardCharsets.UTF_8);
    }

    private List<Object> readArray(boolean raw) throws IOException {
        int count = Integer.parseInt(new String(readLineBytes(), StandardCharsets.US_ASCII));
        if (count < 0) {
            return null;
        }
        List<Object> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int p = readByte();
            list.add(parseByPrefix(p, raw, false));
        }
        return list;
    }

    private Map<Object, Object> readMap(boolean raw) throws IOException {
        int pairs = Integer.parseInt(new String(readLineBytes(), StandardCharsets.US_ASCII));
        if (pairs < 0) {
            return null;
        }
        Map<Object, Object> map = new LinkedHashMap<>(pairs);
        for (int i = 0; i < pairs; i++) {
            Object k = parseByPrefix(readByte(), raw, false);
            Object v = parseByPrefix(readByte(), raw, false);
            map.put(k, v);
        }
        return map;
    }

    private int readByte() throws IOException {
        int b = in.read();
        if (b < 0) {
            throw new EOFException("Server closed connection");
        }
        rxBytes++;
        return b;
    }

    private byte[] readLineBytes() throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream(32);
        for (;;) {
            int b = readByte();
            if (b == '\r') {
                int lf = readByte();
                if (lf != '\n') {
                    throw new IOException("Malformed RESP line ending");
                }
                return line.toByteArray();
            }
            line.write(b);
        }
    }

    private byte[] readExact(int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) {
                throw new EOFException("Unexpected EOF while reading bulk string");
            }
            off += n;
            rxBytes += n;
        }
        return buf;
    }

    private void expectCrlf() throws IOException {
        int cr = readByte();
        int lf = readByte();
        if (cr != '\r' || lf != '\n') {
            throw new IOException("Malformed RESP bulk terminator");
        }
    }

    private static byte[][] toUtf8(String... args) {
        byte[][] out = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            out[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private void closeTransportOnly() {
        open = false;
        try {
            if (tcpSocket != null) {
                tcpSocket.close();
            }
        } catch (IOException ignored) {
        } finally {
            tcpSocket = null;
        }
        try {
            if (unixChannel != null) {
                unixChannel.close();
            }
        } catch (IOException ignored) {
        } finally {
            unixChannel = null;
        }
        in = null;
        out = null;
    }

    /**
     * Thread-safely wake an in-flight blocking socket read/write without nulling stream fields
     * (leaving full cleanup to {@link #close()} once in-flight calls exit).
     */
    void interrupt() {
        closed = true;
        open = false;
        Socket s = this.tcpSocket;
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }
        SocketChannel u = this.unixChannel;
        if (u != null) {
            try {
                u.close();
            } catch (IOException ignored) {
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        closeTransportOnly();
    }

}
