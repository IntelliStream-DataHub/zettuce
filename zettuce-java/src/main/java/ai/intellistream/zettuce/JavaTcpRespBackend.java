package ai.intellistream.zettuce;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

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

    private static final int MAX_RESP_DEPTH = 64;

    private static final int MAX_BULK_LEN = 512 * 1024 * 1024;

    private static final int MAX_INITIAL_COLLECTION_CAP = 1024;

    private static final int MAX_LINE_LEN = 64 * 1024;

    private final String host;

    private final int port;

    private final RdmaConnectionOptions options;

    private final boolean isUnix;

    private final boolean tlsEnabled;

    private final RdmaConnectionOptions.Transport activeTransport;

    private volatile Socket tcpSocket;

    private volatile SocketChannel unixChannel;

    private volatile Selector unixReadSelector;

    private volatile Selector unixWriteSelector;

    private volatile UnixTimeoutInputStream unixIn;

    private BufferedInputStream in;

    private BufferedOutputStream out;

    /* Dynamic session state replayed on reconnect() (CB-6). */
    private int currentDb;

    private int currentRespVersion;

    private String currentUsername;

    private String currentPassword;

    private String currentClientName;

    private record TxTrackedCmd(int index, String cmdUpper, String subUpper, byte[][] args) {
    }

    private final List<TxTrackedCmd> txTracked = new ArrayList<>();

    private int txQueuedCount;

    private final ByteArrayOutputStream batchBuffer = new ByteArrayOutputStream(1024);

    private final List<byte[][]> batchCommands = new ArrayList<>();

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
        TlsOptions tls = options.getTlsOptions();
        this.tlsEnabled = tls != null && tls.isEnabled();
        if (this.tlsEnabled) {
            if (options.getTransport() == RdmaConnectionOptions.Transport.RDMA || this.isUnix) {
                throw new RdmaException("TLS is only supported over TCP transport (cleartext RDMA/UNIX downgrade refused)");
            }
        } else if (options.getTransport() == RdmaConnectionOptions.Transport.RDMA && !this.isUnix) {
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
        this.currentDb = options.getDatabase();
        this.currentRespVersion = options.getRespVersion();
        this.currentUsername = options.getUsername();
        this.currentPassword = options.getPassword();
        this.currentClientName = options.getClientName();
        openTransport();
    }

    private void openTransport() {
        closeTransportOnly();
        try {
            int ioMs = (int) Math.min(Integer.MAX_VALUE, Math.max(0L, options.getIoTimeout().toMillis()));
            if (isUnix) {
                String path = host.startsWith("unix://") ? host.substring("unix://".length()) : host;
                SocketChannel ch = SocketChannel.open(UnixDomainSocketAddress.of(Path.of(path)));
                this.unixChannel = ch;
                // CB-6: Use non-blocking channel + Selector so Unix domain sockets enforce ioTimeout and interrupt().
                ch.configureBlocking(false);
                Selector rSel = Selector.open();
                this.unixReadSelector = rSel;
                Selector wSel = Selector.open();
                this.unixWriteSelector = wSel;
                ch.register(rSel, SelectionKey.OP_READ);
                ch.register(wSel, SelectionKey.OP_WRITE);
                if (closed) {
                    closeTransportOnly();
                    throw new RdmaException("ValkeyRdmaConnection is closed");
                }
                UnixTimeoutInputStream uin = new UnixTimeoutInputStream(ch, rSel, ioMs);
                this.unixIn = uin;
                this.in = new BufferedInputStream(uin, 65536);
                this.out = new BufferedOutputStream(new UnixTimeoutOutputStream(ch, wSel, ioMs), 65536);
            } else {
                Socket sock = new Socket();
                sock.setTcpNoDelay(true);
                sock.setKeepAlive(true);
                tuneTcpKeepAlive(sock);
                if (ioMs > 0) {
                    sock.setSoTimeout(ioMs);
                }
                if (options.getSourceAddress() != null && !options.getSourceAddress().isEmpty()) {
                    sock.bind(new InetSocketAddress(options.getSourceAddress(), 0));
                }
                int connMs = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, options.getConnectTimeout().toMillis()));
                sock.connect(new InetSocketAddress(host, port), connMs);
                // Publish raw socket immediately so interrupt() or TLS setup failure always closes it.
                this.tcpSocket = sock;
                if (closed) {
                    closeTransportOnly();
                    throw new RdmaException("ValkeyRdmaConnection is closed");
                }
                Socket effectiveSock = sock;
                if (this.tlsEnabled) {
                    effectiveSock = wrapTlsSocket(sock, options.getTlsOptions(), connMs, ioMs);
                }
                if (closed) {
                    closeTransportOnly();
                    throw new RdmaException("ValkeyRdmaConnection is closed");
                }
                this.in = new BufferedInputStream(effectiveSock.getInputStream(), 65536);
                this.out = new BufferedOutputStream(effectiveSock.getOutputStream(), 65536);
            }
            this.open = true;
            this.inTransaction = false;
        } catch (RdmaException e) {
            closeTransportOnly();
            throw e;
        } catch (Throwable e) {
            closeTransportOnly();
            if (e instanceof Error err) {
                throw err;
            }
            throw new RdmaException("Pure-Java fallback connect failed (" + host + (isUnix ? "" : ":" + port) + "): "
                    + e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private static void tuneTcpKeepAlive(Socket sock) {
        try {
            for (java.net.SocketOption<?> opt : sock.supportedOptions()) {
                if (opt.type() != Integer.class) {
                    continue;
                }
                String name = opt.name();
                if ("TCP_KEEPIDLE".equals(name)) {
                    sock.setOption((java.net.SocketOption<Integer>) opt, 30);
                } else if ("TCP_KEEPINTERVAL".equals(name)) {
                    sock.setOption((java.net.SocketOption<Integer>) opt, 10);
                } else if ("TCP_KEEPCOUNT".equals(name)) {
                    sock.setOption((java.net.SocketOption<Integer>) opt, 3);
                }
            }
        } catch (UnsupportedOperationException | IOException ignored) {
            // Best-effort keepalive tuning on platforms that expose TCP_KEEP* socket options.
        }
    }

    private static boolean isIpLiteral(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        if (value.indexOf(':') >= 0) {
            return true;
        }
        int dots = 0;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '.') {
                dots++;
            } else if (c < '0' || c > '9') {
                return false;
            }
        }
        return dots == 3;
    }

    private static void loadPemCertificates(Path path, CertificateFactory cf, KeyStore ks, int[] idx)
            throws IOException, GeneralSecurityException {
        byte[] pem = Files.readAllBytes(path);
        Collection<? extends Certificate> certs = cf.generateCertificates(new ByteArrayInputStream(pem));
        for (Certificate c : certs) {
            ks.setCertificateEntry("ca-" + (idx[0]++), c);
        }
    }

    private static PrivateKey loadPemPrivateKey(Path path) throws IOException, GeneralSecurityException {
        String pem = Files.readString(path, StandardCharsets.US_ASCII);
        String beginMarker;
        String endMarker;
        boolean isPkcs1Rsa;
        if (pem.contains("-----BEGIN PRIVATE KEY-----")) {
            beginMarker = "-----BEGIN PRIVATE KEY-----";
            endMarker = "-----END PRIVATE KEY-----";
            isPkcs1Rsa = false;
        } else if (pem.contains("-----BEGIN RSA PRIVATE KEY-----")) {
            beginMarker = "-----BEGIN RSA PRIVATE KEY-----";
            endMarker = "-----END RSA PRIVATE KEY-----";
            isPkcs1Rsa = true;
        } else {
            throw new GeneralSecurityException("No PKCS#8 or PKCS#1 RSA private key PEM block found in " + path);
        }
        int start = pem.indexOf(beginMarker) + beginMarker.length();
        int end = pem.indexOf(endMarker, start);
        if (end < 0) {
            throw new GeneralSecurityException("Malformed PEM private key block in " + path);
        }
        String stripped = pem.substring(start, end).replaceAll("\\s+", "");
        byte[] der = Base64.getDecoder().decode(stripped);
        byte[] pkcs8 = isPkcs1Rsa ? wrapPkcs1RsaAsPkcs8(der) : der;
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(pkcs8);
        for (String alg : new String[] { "RSA", "EC", "Ed25519", "Ed448" }) {
            try {
                return KeyFactory.getInstance(alg).generatePrivate(spec);
            } catch (GeneralSecurityException ignored) {
                // try next key algorithm
            }
        }
        throw new GeneralSecurityException("Unsupported private key algorithm in " + path);
    }

    private static byte[] wrapPkcs1RsaAsPkcs8(byte[] pkcs1) {
        // Minimal DER PKCS#8 PrivateKeyInfo wrapper for RSAPrivateKey (OID 1.2.840.113549.1.1.1)
        byte[] rsaAlgId = new byte[] {
            0x30, 0x0d, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00
        };
        byte[] version = new byte[] { 0x02, 0x01, 0x00 };
        byte[] octHeader = derTagAndLen(0x04, pkcs1.length);
        int innerLen = version.length + rsaAlgId.length + octHeader.length + pkcs1.length;
        byte[] seqHeader = derTagAndLen(0x30, innerLen);
        byte[] out = new byte[seqHeader.length + innerLen];
        int p = 0;
        System.arraycopy(seqHeader, 0, out, p, seqHeader.length);
        p += seqHeader.length;
        System.arraycopy(version, 0, out, p, version.length);
        p += version.length;
        System.arraycopy(rsaAlgId, 0, out, p, rsaAlgId.length);
        p += rsaAlgId.length;
        System.arraycopy(octHeader, 0, out, p, octHeader.length);
        p += octHeader.length;
        System.arraycopy(pkcs1, 0, out, p, pkcs1.length);
        return out;
    }

    private static byte[] derTagAndLen(int tag, int len) {
        if (len < 128) {
            return new byte[] { (byte) tag, (byte) len };
        }
        if (len < 256) {
            return new byte[] { (byte) tag, (byte) 0x81, (byte) len };
        }
        return new byte[] { (byte) tag, (byte) 0x82, (byte) (len >> 8), (byte) len };
    }

    private SSLSocket wrapTlsSocket(Socket rawSock, TlsOptions tls, int connMs, int ioMs)
            throws IOException, GeneralSecurityException {
        TrustManager[] tms = null;
        if (tls.getVerifyMode() == TlsOptions.VerifyMode.NONE) {
            tms = new TrustManager[] { new X509TrustManager() {
                @Override
                public void checkClientTrusted(X509Certificate[] chain, String authType) {
                }

                @Override
                public void checkServerTrusted(X509Certificate[] chain, String authType) {
                }

                @Override
                public X509Certificate[] getAcceptedIssuers() {
                    return new X509Certificate[0];
                }
            } };
        } else if ((tls.getCaCertFile() != null && !tls.getCaCertFile().isEmpty())
                || (tls.getCaCertDir() != null && !tls.getCaCertDir().isEmpty())) {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
            ts.load(null, null);
            int[] idx = new int[] { 0 };
            if (tls.getCaCertFile() != null && !tls.getCaCertFile().isEmpty()) {
                loadPemCertificates(Path.of(tls.getCaCertFile()), cf, ts, idx);
            }
            if (tls.getCaCertDir() != null && !tls.getCaCertDir().isEmpty()) {
                try (Stream<Path> files = Files.list(Path.of(tls.getCaCertDir()))) {
                    for (Path p : files.toList()) {
                        if (Files.isRegularFile(p)) {
                            try {
                                loadPemCertificates(p, cf, ts, idx);
                            } catch (GeneralSecurityException ignored) {
                                // ignore non-cert files in CA directory
                            }
                        }
                    }
                }
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ts);
            tms = tmf.getTrustManagers();
        }

        KeyManager[] kms = null;
        boolean hasCliCert = tls.getClientCertFile() != null && !tls.getClientCertFile().isEmpty();
        boolean hasCliKey = tls.getClientKeyFile() != null && !tls.getClientKeyFile().isEmpty();
        if (hasCliCert || hasCliKey) {
            if (!hasCliCert || !hasCliKey) {
                throw new GeneralSecurityException("mTLS requires both clientCertFile and clientKeyFile");
            }
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> chainCol;
            try (InputStream is = Files.newInputStream(Path.of(tls.getClientCertFile()))) {
                chainCol = cf.generateCertificates(is);
            }
            Certificate[] chain = chainCol.toArray(new Certificate[0]);
            PrivateKey key = loadPemPrivateKey(Path.of(tls.getClientKeyFile()));
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            char[] emptyPass = new char[0];
            ks.setKeyEntry("client", key, emptyPass, chain);
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, emptyPass);
            kms = kmf.getKeyManagers();
        }

        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kms, tms, null);
        String peerHost = (tls.getSniHost() != null && !tls.getSniHost().isEmpty()) ? tls.getSniHost() : host;
        SSLSocket sslSock = (SSLSocket) ctx.getSocketFactory().createSocket(rawSock, peerHost, port, true);
        // Publish SSLSocket before handshake so interrupt() can abort an in-flight TLS handshake.
        this.tcpSocket = sslSock;
        SSLParameters params = sslSock.getSSLParameters();
        if (tls.getMinVersion() == TlsOptions.TlsVersion.TLS_1_3) {
            params.setProtocols(new String[] { "TLSv1.3" });
        } else {
            params.setProtocols(new String[] { "TLSv1.3", "TLSv1.2" });
        }
        if (tls.getVerifyMode() == TlsOptions.VerifyMode.FULL) {
            params.setEndpointIdentificationAlgorithm("HTTPS");
        }
        if (!isIpLiteral(peerHost)) {
            params.setServerNames(List.of(new SNIHostName(peerHost)));
        }
        sslSock.setSSLParameters(params);
        if (connMs > 0) {
            sslSock.setSoTimeout(connMs);
        }
        sslSock.startHandshake();
        // Always restore ioMs (including 0 = infinite timeout) after the handshake completes.
        sslSock.setSoTimeout(ioMs);
        return sslSock;
    }

    boolean isTls() {
        return !closed && tlsEnabled;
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
        txQueuedCount = 0;
        txTracked.clear();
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
        txQueuedCount = 0;
        txTracked.clear();
        openTransport();
        reconnects++;
        boolean wasChanged = sessionChanged;
        try {
            replaySession();
        } catch (Throwable e) {
            closeTransportOnly();
            throw e;
        }
        sessionChanged = wasChanged;
    }

    void replayInitialSession() {
        replaySession();
    }

    private void replaySession() {
        CredentialsProvider provider = options.getCredentialsProvider();
        if (provider != null) {
            Credentials creds = provider.resolve();
            if (creds == null) {
                throw new RdmaException("CredentialsProvider returned null");
            }
            if (creds.password() != null && !creds.password().isEmpty()) {
                if (creds.username() != null && !creds.username().isEmpty()) {
                    executeInternal(false, false, toUtf8("AUTH", creds.username(), creds.password()));
                } else {
                    executeInternal(false, false, toUtf8("AUTH", creds.password()));
                }
            }
        } else if (currentPassword != null && !currentPassword.isEmpty()) {
            if (currentUsername != null && !currentUsername.isEmpty()) {
                executeInternal(false, false, toUtf8("AUTH", currentUsername, currentPassword));
            } else {
                executeInternal(false, false, toUtf8("AUTH", currentPassword));
            }
        }
        if (currentRespVersion == 3) {
            executeInternal(false, false, toUtf8("HELLO", "3"));
        }
        if (currentDb > 0) {
            executeInternal(false, false, toUtf8("SELECT", Integer.toString(currentDb)));
        }
        if (currentClientName != null && !currentClientName.isEmpty()) {
            executeInternal(false, false, toUtf8("CLIENT", "SETNAME", currentClientName));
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
            applyTxStateTransition(cmdUpper, subUpper, false, reply, args);
            return reply;
        } catch (ValkeyCommandException e) {
            applyTxStateTransition(cmdUpper, subUpper, true, null, args);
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

    private static boolean isSessionTrackingCmd(String cmdUpper, String subUpper) {
        return "SELECT".equals(cmdUpper) || "AUTH".equals(cmdUpper) || "HELLO".equals(cmdUpper)
                || ("CLIENT".equals(cmdUpper) && "SETNAME".equals(subUpper))
                || "SUBSCRIBE".equals(cmdUpper) || "PSUBSCRIBE".equals(cmdUpper) || "SSUBSCRIBE".equals(cmdUpper)
                || "UNSUBSCRIBE".equals(cmdUpper) || "PUNSUBSCRIBE".equals(cmdUpper) || "SUNSUBSCRIBE".equals(cmdUpper);
    }

    private static byte[][] copyArgs(byte[][] args) {
        if (args == null) {
            return null;
        }
        byte[][] copy = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            copy[i] = args[i] == null ? null : args[i].clone();
        }
        return copy;
    }

    private void applyImmediateSessionEffect(String cmdUpper, String subUpper, Object reply, byte[][] args) {
        if ("WATCH".equals(cmdUpper)) {
            hasWatch = true;
        } else if ("UNWATCH".equals(cmdUpper)) {
            hasWatch = false;
        } else if ("RESET".equals(cmdUpper)) {
            inTransaction = false;
            hasWatch = false;
            isSubscribed = false;
            txQueuedCount = 0;
            txTracked.clear();
            currentDb = 0;
            currentRespVersion = 2;
            currentUsername = null;
            currentPassword = null;
            currentClientName = null;
            sessionChanged = true;
        } else if ("SELECT".equals(cmdUpper)) {
            sessionChanged = true;
            if (args != null && args.length >= 2 && args[1] != null) {
                try {
                    int db = Integer.parseInt(new String(args[1], StandardCharsets.US_ASCII));
                    if (db >= 0) {
                        currentDb = db;
                    }
                } catch (NumberFormatException ignored) {
                }
            }
        } else if ("AUTH".equals(cmdUpper)) {
            sessionChanged = true;
            if (args != null && args.length == 2 && args[1] != null) {
                currentUsername = null;
                currentPassword = new String(args[1], StandardCharsets.UTF_8);
            } else if (args != null && args.length >= 3 && args[1] != null && args[2] != null) {
                currentUsername = new String(args[1], StandardCharsets.UTF_8);
                currentPassword = new String(args[2], StandardCharsets.UTF_8);
            }
        } else if ("HELLO".equals(cmdUpper)) {
            sessionChanged = true;
            if (args != null && args.length >= 2 && args[1] != null) {
                try {
                    int ver = Integer.parseInt(new String(args[1], StandardCharsets.US_ASCII));
                    if (ver == 2 || ver == 3) {
                        currentRespVersion = ver;
                    }
                } catch (NumberFormatException ignored) {
                }
            }
            if (args != null) {
                int idx = 2;
                while (idx < args.length) {
                    String opt = args[idx] == null ? "" : new String(args[idx], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
                    if ("AUTH".equals(opt) && idx + 2 < args.length && args[idx + 1] != null && args[idx + 2] != null) {
                        currentUsername = new String(args[idx + 1], StandardCharsets.UTF_8);
                        currentPassword = new String(args[idx + 2], StandardCharsets.UTF_8);
                        idx += 3;
                    } else if ("SETNAME".equals(opt) && idx + 1 < args.length && args[idx + 1] != null) {
                        currentClientName = new String(args[idx + 1], StandardCharsets.UTF_8);
                        idx += 2;
                    } else {
                        idx++;
                    }
                }
            }
        } else if ("CLIENT".equals(cmdUpper) && "SETNAME".equals(subUpper)) {
            sessionChanged = true;
            if (args != null && args.length >= 3 && args[2] != null) {
                currentClientName = new String(args[2], StandardCharsets.UTF_8);
            }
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

    private void applyTxStateTransition(String cmdUpper, String subUpper, boolean isError, Object reply, byte[][] args) {
        if ("EXEC".equals(cmdUpper)) {
            boolean wasInTx = inTransaction;
            inTransaction = false;
            if (wasInTx) {
                hasWatch = false;
            }
            if (!isError && reply instanceof List<?> execReplies) {
                for (TxTrackedCmd tc : txTracked) {
                    if (tc.index() < execReplies.size()) {
                        Object elem = execReplies.get(tc.index());
                        if (!(elem instanceof ValkeyCommandException)) {
                            applyImmediateSessionEffect(tc.cmdUpper(), tc.subUpper(), elem, tc.args());
                        }
                    }
                }
            }
            txQueuedCount = 0;
            txTracked.clear();
            return;
        }
        if ("DISCARD".equals(cmdUpper)) {
            if (!isError) {
                inTransaction = false;
                hasWatch = false;
                txQueuedCount = 0;
                txTracked.clear();
            }
            return;
        }
        if ("RESET".equals(cmdUpper)) {
            if (!isError) {
                applyImmediateSessionEffect(cmdUpper, subUpper, reply, args);
            }
            return;
        }
        // Commands queued inside MULTI do not take effect until EXEC commits (CE-7 / CB-6).
        if (inTransaction) {
            if (!isError) {
                if (isSessionTrackingCmd(cmdUpper, subUpper)) {
                    txTracked.add(new TxTrackedCmd(txQueuedCount, cmdUpper, subUpper, copyArgs(args)));
                }
                txQueuedCount++;
            }
            return;
        }
        if (isError) {
            return;
        }
        if ("MULTI".equals(cmdUpper)) {
            inTransaction = true;
            txQueuedCount = 0;
            txTracked.clear();
            return;
        }
        applyImmediateSessionEffect(cmdUpper, subUpper, reply, args);
    }

    void batchReset() {
        batchBuffer.reset();
        batchCommands.clear();
        batchCount = 0;
    }

    void batchAdd(String... args) {
        try {
            byte[][] encoded = toUtf8(args);
            writeCommandToBuffer(batchBuffer, encoded);
            batchCommands.add(encoded);
            batchCount++;
        } catch (IOException e) {
            throw new RdmaException("Failed to encode batch command", e);
        }
    }

    void batchAddRaw(byte[]... args) {
        try {
            writeCommandToBuffer(batchBuffer, args);
            batchCommands.add(args);
            batchCount++;
        } catch (IOException e) {
            throw new RdmaException("Failed to encode raw batch command", e);
        }
    }

    List<Object> batchExec(boolean discard) {
        return batchExec(discard, false);
    }

    List<Object> batchExec(boolean discard, boolean rawBytes) {
        if (closed || !open) {
            throw new RdmaException("ValkeyRdmaConnection is not connected");
        }
        int n = batchCount;
        byte[] payload = batchBuffer.toByteArray();
        List<byte[][]> cmds = new ArrayList<>(batchCommands);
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
                Object r = readReplyAllowError(rawBytes);
                if (readIdx < cmds.size()) {
                    byte[][] argv = cmds.get(readIdx);
                    String c0 = argv.length > 0 && argv[0] != null
                            ? new String(argv[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT)
                            : "";
                    String c1 = argv.length > 1 && argv[1] != null
                            ? new String(argv[1], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT)
                            : "";
                    applyTxStateTransition(c0, c1, r instanceof ValkeyCommandException, r, argv);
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
                byte[][] argv = cmds.get(j);
                String c = argv.length > 0 && argv[0] != null
                        ? new String(argv[0], StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT)
                        : "";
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
                readArray(raw, 1);
                continue;
            }
            return parseByPrefix(prefix, raw, true, 0);
        }
    }

    private Object readReplyAllowError(boolean rawBytes) throws IOException {
        for (;;) {
            int prefix = readByte();
            if (prefix == '>') {
                readArray(false, 1);
                continue;
            }
            return parseByPrefix(prefix, rawBytes, false, 0);
        }
    }

    /**
     * Wait up to {@code timeoutMs} for a single unsolicited RESP3 Push frame (or other server-initiated frame).
     * Returns {@code null} on clean idle timeout before any byte arrived; throws {@link RdmaException} on EOF,
     * interrupt, or mid-frame timeout.
     */
    Object pollPush(int timeoutMs) {
        if (closed || !open) {
            throw new RdmaException("Connection is not open");
        }
        int prevTmo = (int) Math.min(Integer.MAX_VALUE, options.getIoTimeout().toMillis());
        int effTmo = timeoutMs < 0 ? prevTmo : Math.max(1, timeoutMs);
        Socket sock = this.tcpSocket;
        UnixTimeoutInputStream uin = this.unixIn;
        try {
            if (sock != null) {
                sock.setSoTimeout(effTmo);
            } else if (uin != null) {
                uin.setTimeoutMs(effTmo);
            }
            int prefix;
            try {
                prefix = readByte();
            } catch (SocketTimeoutException ste) {
                return null;
            }
            int bodyTmo = prevTmo == 0 ? 0 : Math.max(prevTmo, effTmo);
            if (sock != null) {
                sock.setSoTimeout(bodyTmo);
            } else if (uin != null) {
                uin.setTimeoutMs(bodyTmo);
            }
            if (prefix == '>') {
                return readArray(false, 1);
            }
            return parseByPrefix(prefix, false, false, 0);
        } catch (IOException e) {
            closeTransportOnly();
            throw new RdmaException("pollPush failed: " + e.getMessage(), e);
        } finally {
            if (open) {
                if (sock != null) {
                    try {
                        sock.setSoTimeout(prevTmo);
                    } catch (IOException ignored) {
                    }
                } else if (uin != null) {
                    uin.setTimeoutMs(prevTmo);
                }
            }
        }
    }

    /** Transmit a raw RESP PING without reading replies (used for push-safe tracking heartbeats). */
    void sendPing() {
        if (closed || !open) {
            throw new RdmaException("Connection is not open");
        }
        if (batchCount > 0) {
            throw new RdmaException("sendPing: cannot send raw PING while a batch is in progress");
        }
        try {
            byte[] pingBytes = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
            out.write(pingBytes);
            out.flush();
            txBytes += pingBytes.length;
            txOps++;
            sessionChanged = true;
        } catch (IOException e) {
            closeTransportOnly();
            throw new RdmaException("sendPing failed: " + e.getMessage(), e);
        }
    }

    private static int parseRespInt(byte[] line, String what) throws IOException {
        try {
            return Integer.parseInt(new String(line, StandardCharsets.US_ASCII));
        } catch (NumberFormatException e) {
            throw new IOException("RESP: invalid " + what, e);
        }
    }

    private static long parseRespLong(byte[] line, String what) throws IOException {
        try {
            return Long.parseLong(new String(line, StandardCharsets.US_ASCII));
        } catch (NumberFormatException e) {
            throw new IOException("RESP: invalid " + what, e);
        }
    }

    private Object parseByPrefix(int prefix, boolean raw, boolean throwOnError, int depth) throws IOException {
        if (depth > MAX_RESP_DEPTH) {
            throw new IOException("RESP: max nesting depth (" + MAX_RESP_DEPTH + ") exceeded");
        }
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
            case ':' -> parseRespLong(readLineBytes(), "integer");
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
                if ("inf".equalsIgnoreCase(s) || "+inf".equalsIgnoreCase(s)) {
                    yield Double.POSITIVE_INFINITY;
                }
                if ("-inf".equalsIgnoreCase(s)) {
                    yield Double.NEGATIVE_INFINITY;
                }
                if ("nan".equalsIgnoreCase(s)) {
                    yield Double.NaN;
                }
                try {
                    yield Double.parseDouble(s);
                } catch (NumberFormatException e) {
                    throw new IOException("RESP: invalid double: " + s, e);
                }
            }
            case '*', '~' -> readArray(raw, depth + 1);
            case '%' -> readMap(raw, depth + 1);
            default -> throw new IOException("Unexpected RESP prefix byte: " + prefix);
        };
    }

    private Object readBulk(boolean raw) throws IOException {
        int len = parseRespInt(readLineBytes(), "bulk length");
        if (len == -1) {
            return null;
        }
        if (len < -1 || len > MAX_BULK_LEN) {
            throw new IOException("RESP: bulk length out of range: " + len);
        }
        byte[] data = readExact(len);
        expectCrlf();
        return raw ? data : new String(data, StandardCharsets.UTF_8);
    }

    private List<Object> readArray(boolean raw, int depth) throws IOException {
        if (depth > MAX_RESP_DEPTH) {
            throw new IOException("RESP: max nesting depth (" + MAX_RESP_DEPTH + ") exceeded");
        }
        int count = parseRespInt(readLineBytes(), "array length");
        if (count == -1) {
            return null;
        }
        if (count < -1) {
            throw new IOException("RESP: array length out of range: " + count);
        }
        // CB-6: Cap initial allocation so a hostile *2000000000 header cannot trigger OutOfMemoryError.
        List<Object> list = new ArrayList<>(Math.min(count, MAX_INITIAL_COLLECTION_CAP));
        for (int i = 0; i < count; i++) {
            int p = readByte();
            list.add(parseByPrefix(p, raw, false, depth));
        }
        return list;
    }

    private Map<Object, Object> readMap(boolean raw, int depth) throws IOException {
        if (depth > MAX_RESP_DEPTH) {
            throw new IOException("RESP: max nesting depth (" + MAX_RESP_DEPTH + ") exceeded");
        }
        int pairs = parseRespInt(readLineBytes(), "map length");
        if (pairs == -1) {
            return null;
        }
        if (pairs < -1) {
            throw new IOException("RESP: map length out of range: " + pairs);
        }
        Map<Object, Object> map = new LinkedHashMap<>(Math.min(pairs, MAX_INITIAL_COLLECTION_CAP));
        for (int i = 0; i < pairs; i++) {
            Object k = parseByPrefix(readByte(), raw, false, depth);
            Object v = parseByPrefix(readByte(), raw, false, depth);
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
            if (line.size() >= MAX_LINE_LEN) {
                throw new IOException("RESP: line exceeds maximum length (" + MAX_LINE_LEN + ")");
            }
            line.write(b);
        }
    }

    private byte[] readExact(int len) throws IOException {
        if (len <= 65536) {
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
        // CB-6: Grow incrementally for large declared bulk lengths so a hostile
        // $536870912 header with no payload throws EOF/timeout instead of OOM.
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream(65536);
        byte[] chunk = new byte[65536];
        int remaining = len;
        while (remaining > 0) {
            int n = in.read(chunk, 0, Math.min(chunk.length, remaining));
            if (n < 0) {
                throw new EOFException("Unexpected EOF while reading bulk string");
            }
            outBuf.write(chunk, 0, n);
            remaining -= n;
            rxBytes += n;
        }
        return outBuf.toByteArray();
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
            if (unixReadSelector != null) {
                unixReadSelector.close();
            }
        } catch (IOException ignored) {
        } finally {
            unixReadSelector = null;
        }
        try {
            if (unixWriteSelector != null) {
                unixWriteSelector.close();
            }
        } catch (IOException ignored) {
        } finally {
            unixWriteSelector = null;
        }
        try {
            if (unixChannel != null) {
                unixChannel.close();
            }
        } catch (IOException ignored) {
        } finally {
            unixChannel = null;
        }
        unixIn = null;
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
        Selector rSel = this.unixReadSelector;
        if (rSel != null) {
            rSel.wakeup();
        }
        Selector wSel = this.unixWriteSelector;
        if (wSel != null) {
            wSel.wakeup();
        }
    }

    @Override
    public void close() {
        closed = true;
        closeTransportOnly();
    }

    private static final class UnixTimeoutInputStream extends InputStream {

        private final SocketChannel ch;

        private final Selector selector;

        private volatile int timeoutMs;

        private final byte[] single = new byte[1];

        UnixTimeoutInputStream(SocketChannel ch, Selector selector, int timeoutMs) {
            this.ch = ch;
            this.selector = selector;
            this.timeoutMs = timeoutMs;
        }

        void setTimeoutMs(int timeoutMs) {
            this.timeoutMs = timeoutMs;
        }

        @Override
        public int read() throws IOException {
            int n = read(single, 0, 1);
            return n < 0 ? -1 : (single[0] & 0xFF);
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            ByteBuffer bb = ByteBuffer.wrap(b, off, len);
            int n = ch.read(bb);
            if (n != 0) {
                return n;
            }
            long deadlineNs = timeoutMs > 0 ? System.nanoTime() + timeoutMs * 1_000_000L : 0L;
            for (;;) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedIOException("Interrupted while reading from Unix domain socket");
                }
                if (!ch.isOpen() || !selector.isOpen()) {
                    throw new IOException("Unix domain socket closed");
                }
                int ready;
                if (timeoutMs > 0) {
                    long remMs = (deadlineNs - System.nanoTime() + 999_999L) / 1_000_000L;
                    if (remMs <= 0L) {
                        throw new SocketTimeoutException("Unix domain socket read timed out after " + timeoutMs + "ms");
                    }
                    ready = selector.select(remMs);
                } else {
                    ready = selector.select();
                }
                selector.selectedKeys().clear();
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedIOException("Interrupted while reading from Unix domain socket");
                }
                if (!ch.isOpen()) {
                    throw new IOException("Unix domain socket closed");
                }
                n = ch.read(bb);
                if (n != 0) {
                    return n;
                }
                if (ready == 0 && timeoutMs > 0 && System.nanoTime() >= deadlineNs) {
                    throw new SocketTimeoutException("Unix domain socket read timed out after " + timeoutMs + "ms");
                }
            }
        }

    }

    private static final class UnixTimeoutOutputStream extends OutputStream {

        private final SocketChannel ch;

        private final Selector selector;

        private final int timeoutMs;

        private final byte[] single = new byte[1];

        UnixTimeoutOutputStream(SocketChannel ch, Selector selector, int timeoutMs) {
            this.ch = ch;
            this.selector = selector;
            this.timeoutMs = timeoutMs;
        }

        @Override
        public void write(int b) throws IOException {
            single[0] = (byte) b;
            write(single, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return;
            }
            ByteBuffer bb = ByteBuffer.wrap(b, off, len);
            long deadlineNs = timeoutMs > 0 ? System.nanoTime() + timeoutMs * 1_000_000L : 0L;
            while (bb.hasRemaining()) {
                int n = ch.write(bb);
                if (n > 0) {
                    continue;
                }
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedIOException("Interrupted while writing to Unix domain socket");
                }
                if (!ch.isOpen() || !selector.isOpen()) {
                    throw new IOException("Unix domain socket closed");
                }
                int ready;
                if (timeoutMs > 0) {
                    long remMs = (deadlineNs - System.nanoTime() + 999_999L) / 1_000_000L;
                    if (remMs <= 0L) {
                        throw new SocketTimeoutException("Unix domain socket write timed out after " + timeoutMs + "ms");
                    }
                    ready = selector.select(remMs);
                } else {
                    ready = selector.select();
                }
                selector.selectedKeys().clear();
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedIOException("Interrupted while writing to Unix domain socket");
                }
                if (ready == 0 && timeoutMs > 0 && System.nanoTime() >= deadlineNs) {
                    throw new SocketTimeoutException("Unix domain socket write timed out after " + timeoutMs + "ms");
                }
            }
        }

    }

}
