/*-------------------------------------------------------------------------
 *
 * RdmaNative.java
 *      Java Foreign Function & Memory (FFM) API bindings to libvalkey_rdma_ffm.so.
 *
 * BIG PICTURE
 * -----------
 * This class is the sole bridge between the JVM and our native C RDMA library
 * (native/src/valkey_rdma_ffm.c). Instead of JNI (which imposes safepoint
 * transitions, JNIEnv marshaling, and heap pinning overhead on every call), we
 * bind every C symbol once at class-load time via Linker.nativeLinker().
 *
 * Critical vs. regular downcall classification:
 *   - CRITICAL (Linker.Option.critical(false)): Pure userspace C calls that
 *     never block on syscalls and never upcall into Java (rxPoll, txCommit,
 *     rxConsume, isConnected, and the TX/RX buffer metadata accessors). The
 *     JIT compiles these down to direct native call instructions with minimal
 *     stub overhead (~5-15 ns), making tight RDMA polling loops competitive
 *     with native C.
 *   - REGULAR: Blocking or kernel-entering operations (connect, close,
 *     txAcquire, write, rxWait, processEvents, selectorPoll) that must allow
 *     JVM safepoints/GC to proceed while waiting in epoll_wait().
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Java Foreign Function &amp; Memory (FFM) API bindings to {@code libvalkey_rdma_ffm.so}.
 * <p>
 * Non-blocking userspace hot-path calls ({@link #rxPoll}, {@link #txCommit}, {@link #rxConsume}, and buffer accessors) are
 * bound with {@link Linker.Option#critical(boolean) critical(false)} to eliminate JNI/safepoint transition overhead and achieve
 * C-like microsecond RDMA latency.
 *
 * @since 8.0
 */
public final class RdmaNative {

    public static final int OK = 0;

    public static final int ERR = -1;

    public static final int EOF = -2;

    public static final int TIMEOUT = -3;

    public static final int AGAIN = -4;

    public static final int UNAVAIL = -5;

    /*
     * Byte offsets into the 64-byte valkey_rdma_state_t header at offset 0 of every native valkey_rdma_conn_t handle. Keep
     * strictly synchronized with native/include/valkey_rdma_ffm.h.
     */
    public static final long STATE_BYTE_SIZE = 64L;

    public static final long OFF_TX_OFFSET = 0L;

    public static final long OFF_TX_LENGTH = 4L;

    public static final long OFF_RX_OFFSET = 8L;

    public static final long OFF_RECV_OFFSET = 12L;

    public static final long OFF_RECV_LENGTH = 16L;

    public static final long OFF_CONNECTED = 20L;

    public static final long OFF_TX_GEN = 24L;

    public static final long OFF_RX_GEN = 32L;

    private static final String LIB_NAME = "libvalkey_rdma_ffm.so";

    private static final String LIB_PROPERTY = "lettuce.rdma.library.path";

    private static final Throwable NATIVE_UNAVAILABILITY_CAUSE;

    private static final boolean NATIVE_AVAILABLE;

    private static final Throwable UNAVAILABILITY_CAUSE;

    private static final boolean AVAILABLE;

    private static final SymbolLookup LIBRARY_LOOKUP;

    private static final MethodHandle MH_INIT;

    private static final MethodHandle MH_IS_AVAILABLE;

    private static final MethodHandle MH_CONNECT;

    private static final MethodHandle MH_CLOSE;

    private static final MethodHandle MH_IS_CONNECTED;

    private static final MethodHandle MH_LAST_ERROR;

    private static final MethodHandle MH_TX_ACQUIRE;

    private static final MethodHandle MH_TX_COMMIT;

    private static final MethodHandle MH_TX_COMMIT_AND_POLL;

    private static final MethodHandle MH_WRITE;

    private static final MethodHandle MH_RX_POLL;

    private static final MethodHandle MH_RX_POLL_SPIN;

    private static final MethodHandle MH_RX_WAIT;

    private static final MethodHandle MH_RX_CONSUME;

    private static final MethodHandle MH_PROCESS_EVENTS;

    private static final MethodHandle MH_RX_BASE;

    private static final MethodHandle MH_RX_CAPACITY;

    private static final MethodHandle MH_RX_POS;

    private static final MethodHandle MH_RX_AVAILABLE;

    private static final MethodHandle MH_TX_BASE;

    private static final MethodHandle MH_TX_CAPACITY;

    private static final MethodHandle MH_TX_POS;

    private static final MethodHandle MH_TX_AVAILABLE;

    private static final MethodHandle MH_EPOLL_FD;

    private static final MethodHandle MH_ARM_CQ;

    private static final MethodHandle MH_SELECTOR_CREATE;

    private static final MethodHandle MH_SELECTOR_DESTROY;

    private static final MethodHandle MH_SELECTOR_ADD;

    private static final MethodHandle MH_SELECTOR_REMOVE;

    private static final MethodHandle MH_SELECTOR_WAKEUP;

    private static final MethodHandle MH_SELECTOR_POLL;

    static {
        Throwable nativeCause = null;
        boolean nativeAvail = false;
        Throwable cause = null;
        SymbolLookup loadedLookup = null;
        MethodHandle init = null;
        MethodHandle isAvail = null;
        MethodHandle connect = null;
        MethodHandle close = null;
        MethodHandle isConnected = null;
        MethodHandle lastError = null;
        MethodHandle txAcquire = null;
        MethodHandle txCommit = null;
        MethodHandle txCommitAndPoll = null;
        MethodHandle write = null;
        MethodHandle rxPoll = null;
        MethodHandle rxPollSpin = null;
        MethodHandle rxWait = null;
        MethodHandle rxConsume = null;
        MethodHandle processEvents = null;
        MethodHandle rxBase = null;
        MethodHandle rxCapacity = null;
        MethodHandle rxPos = null;
        MethodHandle rxAvailable = null;
        MethodHandle txBase = null;
        MethodHandle txCapacity = null;
        MethodHandle txPos = null;
        MethodHandle txAvailable = null;
        MethodHandle epollFd = null;
        MethodHandle armCq = null;
        MethodHandle selCreate = null;
        MethodHandle selDestroy = null;
        MethodHandle selAdd = null;
        MethodHandle selRemove = null;
        MethodHandle selWakeup = null;
        MethodHandle selPoll = null;
        boolean avail = false;

        try {
            SymbolLookup lookup = loadNativeLibrary();
            loadedLookup = lookup;
            Linker linker = Linker.nativeLinker();
            Linker.Option critical = Linker.Option.critical(false);

            init = downcall(linker, lookup, "valkey_rdma_init", FunctionDescriptor.of(ValueLayout.JAVA_INT));
            isAvail = downcall(linker, lookup, "valkey_rdma_is_available", FunctionDescriptor.of(ValueLayout.JAVA_INT));

            connect = downcall(linker, lookup, "valkey_rdma_connect",
                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                            ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                            ValueLayout.JAVA_INT));
            close = downcall(linker, lookup, "valkey_rdma_close", FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
            isConnected = downcall(linker, lookup, "valkey_rdma_is_connected",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            lastError = downcall(linker, lookup, "valkey_rdma_last_error",
                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS));

            txAcquire = downcall(linker, lookup, "valkey_rdma_tx_acquire", FunctionDescriptor.of(ValueLayout.JAVA_LONG,
                    ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
            txCommit = downcall(linker, lookup, "valkey_rdma_tx_commit",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT), critical);
            txCommitAndPoll = downcall(linker, lookup, "valkey_rdma_tx_commit_and_poll", FunctionDescriptor
                    .of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT), critical);
            write = downcall(linker, lookup, "valkey_rdma_write", FunctionDescriptor.of(ValueLayout.JAVA_LONG,
                    ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));

            rxPoll = downcall(linker, lookup, "valkey_rdma_rx_poll",
                    FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS), critical);
            rxPollSpin = downcall(linker, lookup, "valkey_rdma_rx_poll_spin",
                    FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS, ValueLayout.JAVA_INT), critical);
            rxWait = downcall(linker, lookup, "valkey_rdma_rx_wait", FunctionDescriptor.of(ValueLayout.JAVA_LONG,
                    ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
            rxConsume = downcall(linker, lookup, "valkey_rdma_rx_consume",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT), critical);
            processEvents = downcall(linker, lookup, "valkey_rdma_process_events",
                    FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS));

            rxBase = downcall(linker, lookup, "valkey_rdma_rx_base",
                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS), critical);
            rxCapacity = downcall(linker, lookup, "valkey_rdma_rx_capacity",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            rxPos = downcall(linker, lookup, "valkey_rdma_rx_pos",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            rxAvailable = downcall(linker, lookup, "valkey_rdma_rx_available",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);

            txBase = downcall(linker, lookup, "valkey_rdma_tx_base",
                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS), critical);
            txCapacity = downcall(linker, lookup, "valkey_rdma_tx_capacity",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            txPos = downcall(linker, lookup, "valkey_rdma_tx_pos",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            txAvailable = downcall(linker, lookup, "valkey_rdma_tx_available",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);

            epollFd = downcall(linker, lookup, "valkey_rdma_epoll_fd",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
            armCq = downcall(linker, lookup, "valkey_rdma_arm_cq",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);

            selCreate = downcall(linker, lookup, "valkey_rdma_selector_create", FunctionDescriptor.of(ValueLayout.ADDRESS));
            selDestroy = downcall(linker, lookup, "valkey_rdma_selector_destroy",
                    FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
            selAdd = downcall(linker, lookup, "valkey_rdma_selector_add", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                    ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));
            selRemove = downcall(linker, lookup, "valkey_rdma_selector_remove",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
            selWakeup = downcall(linker, lookup, "valkey_rdma_selector_wakeup",
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
            selPoll = downcall(linker, lookup, "valkey_rdma_selector_poll", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                    ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));

            nativeAvail = true;

            if (Boolean.getBoolean("zettuce.disable.rdma")) {
                cause = new RdmaException("RDMA transport disabled via -Dzettuce.disable.rdma=true");
            } else {
                int rc = (int) init.invokeExact();
                if (rc == OK) {
                    avail = ((int) isAvail.invokeExact()) == 1;
                } else {
                    cause = new RdmaException(
                            "RDMA runtime libraries (librdmacm.so.1 / libibverbs.so.1) are not available on this host");
                }
            }
        } catch (Throwable t) {
            nativeCause = t;
            cause = t;
            nativeAvail = false;
            avail = false;
        }

        MH_INIT = init;
        MH_IS_AVAILABLE = isAvail;
        MH_CONNECT = connect;
        MH_CLOSE = close;
        MH_IS_CONNECTED = isConnected;
        MH_LAST_ERROR = lastError;
        MH_TX_ACQUIRE = txAcquire;
        MH_TX_COMMIT = txCommit;
        MH_TX_COMMIT_AND_POLL = txCommitAndPoll;
        MH_WRITE = write;
        MH_RX_POLL = rxPoll;
        MH_RX_POLL_SPIN = rxPollSpin;
        MH_RX_WAIT = rxWait;
        MH_RX_CONSUME = rxConsume;
        MH_PROCESS_EVENTS = processEvents;
        MH_RX_BASE = rxBase;
        MH_RX_CAPACITY = rxCapacity;
        MH_RX_POS = rxPos;
        MH_RX_AVAILABLE = rxAvailable;
        MH_TX_BASE = txBase;
        MH_TX_CAPACITY = txCapacity;
        MH_TX_POS = txPos;
        MH_TX_AVAILABLE = txAvailable;
        MH_EPOLL_FD = epollFd;
        MH_ARM_CQ = armCq;
        MH_SELECTOR_CREATE = selCreate;
        MH_SELECTOR_DESTROY = selDestroy;
        MH_SELECTOR_ADD = selAdd;
        MH_SELECTOR_REMOVE = selRemove;
        MH_SELECTOR_WAKEUP = selWakeup;
        MH_SELECTOR_POLL = selPoll;
        NATIVE_UNAVAILABILITY_CAUSE = nativeCause;
        NATIVE_AVAILABLE = nativeAvail;
        UNAVAILABILITY_CAUSE = cause;
        AVAILABLE = avail;
        LIBRARY_LOOKUP = loadedLookup;
    }

    public static SymbolLookup symbolLookup() {
        ensureNativeAvailable();
        return LIBRARY_LOOKUP;
    }

    private RdmaNative() {
    }

    private static MethodHandle downcall(Linker linker, SymbolLookup lookup, String name, FunctionDescriptor desc,
            Linker.Option... options) {
        MemorySegment sym = lookup.find(name).orElseThrow(() -> new UnsatisfiedLinkError("Missing native symbol: " + name));
        return linker.downcallHandle(sym, desc, options);
    }

    private static SymbolLookup loadNativeLibrary() throws IOException {
        String osName = System.getProperty("os.name", "").toLowerCase();
        if (!osName.contains("linux")) {
            throw new UnsupportedOperationException("Valkey RDMA is currently supported on Linux only (os=" + osName + ")");
        }

        // 1. Explicit system property
        String configured = System.getProperty(LIB_PROPERTY);
        if (configured != null && !configured.isEmpty()) {
            Path p = Path.of(configured);
            if (Files.isRegularFile(p)) {
                return SymbolLookup.libraryLookup(p, Arena.global());
            }
        }

        // 2. Local build tree (dev/test convenience)
        Path localBuild = Path.of("zettuce-c", "build", LIB_NAME).toAbsolutePath();
        if (Files.isRegularFile(localBuild)) {
            return SymbolLookup.libraryLookup(localBuild, Arena.global());
        }
        Path siblingBuild = Path.of("..", "zettuce-c", "build", LIB_NAME).toAbsolutePath();
        if (Files.isRegularFile(siblingBuild)) {
            return SymbolLookup.libraryLookup(siblingBuild, Arena.global());
        }

        // 3. Bundled classpath resource
        String arch = normalizeArch(System.getProperty("os.arch", "x86_64"));
        String resourcePath = "/META-INF/native/linux-" + arch + "/" + LIB_NAME;
        try (InputStream is = RdmaNative.class.getResourceAsStream(resourcePath)) {
            if (is != null) {
                Path tmp = Files.createTempFile("libvalkey_rdma_ffm-", ".so");
                tmp.toFile().deleteOnExit();
                Files.copy(is, tmp, StandardCopyOption.REPLACE_EXISTING);
                return SymbolLookup.libraryLookup(tmp, Arena.global());
            }
        }

        // 4. Standard system library path
        return SymbolLookup.libraryLookup(LIB_NAME, Arena.global());
    }

    private static String normalizeArch(String arch) {
        if ("amd64".equalsIgnoreCase(arch) || "x86_64".equalsIgnoreCase(arch)) {
            return "x86_64";
        }
        if ("aarch64".equalsIgnoreCase(arch) || "arm64".equalsIgnoreCase(arch)) {
            return "aarch64";
        }
        return arch;
    }

    /**
     * Returns {@code true} if the native {@code libvalkey_rdma_ffm.so} engine loaded on this host. When {@code true},
     * native Linux {@code TCP} ({@code io_uring}/{@code epoll}), {@code UNIX}, and {@code AUTO} transports are available even
     * if {@code librdmacm.so.1} / {@code libibverbs.so.1} are not installed.
     */
    public static boolean isNativeAvailable() {
        return NATIVE_AVAILABLE;
    }

    public static Throwable nativeUnavailabilityCause() {
        return NATIVE_UNAVAILABILITY_CAUSE;
    }

    public static void ensureNativeAvailable() {
        if (!NATIVE_AVAILABLE) {
            throw new RdmaException("Zettuce native library (" + LIB_NAME + ") is not available", NATIVE_UNAVAILABILITY_CAUSE);
        }
    }

    /**
     * Returns {@code true} if RDMA verbs runtime libraries ({@code librdmacm.so.1} and {@code libibverbs.so.1}) are available.
     */
    public static boolean isAvailable() {
        return AVAILABLE;
    }

    public static boolean isRdmaAvailable() {
        return AVAILABLE;
    }

    public static Throwable unavailabilityCause() {
        return UNAVAILABILITY_CAUSE;
    }

    public static void ensureAvailable() {
        if (!AVAILABLE) {
            throw new RdmaException("Valkey RDMA native transport is not available", UNAVAILABILITY_CAUSE);
        }
    }

    public static MemorySegment connect(String host, int port, RdmaConnectionOptions options) {
        ensureAvailable();
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment hostSeg = arena.allocateFrom(host);
            MemorySegment srcSeg = options.getSourceAddress() != null ? arena.allocateFrom(options.getSourceAddress())
                    : MemorySegment.NULL;
            MemorySegment errBuf = arena.allocate(256);

            MemorySegment conn = (MemorySegment) MH_CONNECT.invokeExact(hostSeg, port, srcSeg, options.getRxBufferSize(),
                    Math.toIntExact(options.getConnectTimeout().toMillis()), options.isBusyPoll() ? 1 : 0, errBuf, 256);
            if (conn.equals(MemorySegment.NULL)) {
                String err = errBuf.getString(0);
                throw new RdmaException(
                        "Failed to connect to Valkey RDMA " + host + ":" + port + (err.isEmpty() ? "" : ": " + err));
            }
            return conn;
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("RDMA connect error", t);
        }
    }

    public static void close(MemorySegment conn) {
        if (conn == null || conn.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_CLOSE.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA close error", t);
        }
    }

    public static boolean isConnected(MemorySegment conn) {
        if (conn == null || conn.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_IS_CONNECTED.invokeExact(conn)) == 1;
        } catch (Throwable t) {
            throw new RdmaException("RDMA isConnected error", t);
        }
    }

    public static String lastError(MemorySegment conn) {
        if (conn == null || conn.equals(MemorySegment.NULL)) {
            return "null connection";
        }
        try {
            MemorySegment strPtr = (MemorySegment) MH_LAST_ERROR.invokeExact(conn);
            if (strPtr.equals(MemorySegment.NULL)) {
                return "";
            }
            return strPtr.reinterpret(256).getString(0);
        } catch (Throwable t) {
            return "unknown error: " + t.getMessage();
        }
    }

    public static long txAcquire(MemorySegment conn, int timeoutMs) {
        try {
            return (long) MH_TX_ACQUIRE.invokeExact(conn, MemorySegment.NULL, timeoutMs);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txAcquire error", t);
        }
    }

    public static int txCommit(MemorySegment conn, int length) {
        try {
            return (int) MH_TX_COMMIT.invokeExact(conn, length);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txCommit error", t);
        }
    }

    public static long txCommitAndPoll(MemorySegment conn, int length, int maxSpins) {
        try {
            return (long) MH_TX_COMMIT_AND_POLL.invokeExact(conn, length, maxSpins);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txCommitAndPoll error", t);
        }
    }

    public static long write(MemorySegment conn, MemorySegment data, int length, int timeoutMs) {
        try {
            return (long) MH_WRITE.invokeExact(conn, data, length, timeoutMs);
        } catch (Throwable t) {
            throw new RdmaException("RDMA write error", t);
        }
    }

    public static long rxPoll(MemorySegment conn) {
        try {
            return (long) MH_RX_POLL.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxPoll error", t);
        }
    }

    public static long rxPollSpin(MemorySegment conn, int maxSpins) {
        try {
            return (long) MH_RX_POLL_SPIN.invokeExact(conn, maxSpins);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxPollSpin error", t);
        }
    }

    public static long rxWait(MemorySegment conn, int timeoutMs, int spinMicros) {
        try {
            return (long) MH_RX_WAIT.invokeExact(conn, timeoutMs, spinMicros);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxWait error", t);
        }
    }

    public static int rxConsume(MemorySegment conn, int consumed) {
        try {
            return (int) MH_RX_CONSUME.invokeExact(conn, consumed);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxConsume error", t);
        }
    }

    public static long processEvents(MemorySegment conn) {
        try {
            return (long) MH_PROCESS_EVENTS.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA processEvents error", t);
        }
    }

    public static MemorySegment rxBase(MemorySegment conn) {
        try {
            return (MemorySegment) MH_RX_BASE.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxBase error", t);
        }
    }

    public static int rxCapacity(MemorySegment conn) {
        try {
            return (int) MH_RX_CAPACITY.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxCapacity error", t);
        }
    }

    public static int rxPos(MemorySegment conn) {
        try {
            return (int) MH_RX_POS.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxPos error", t);
        }
    }

    public static int rxAvailable(MemorySegment conn) {
        try {
            return (int) MH_RX_AVAILABLE.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA rxAvailable error", t);
        }
    }

    public static MemorySegment txBase(MemorySegment conn) {
        try {
            return (MemorySegment) MH_TX_BASE.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txBase error", t);
        }
    }

    public static int txCapacity(MemorySegment conn) {
        try {
            return (int) MH_TX_CAPACITY.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txCapacity error", t);
        }
    }

    public static int txPos(MemorySegment conn) {
        try {
            return (int) MH_TX_POS.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txPos error", t);
        }
    }

    public static int txAvailable(MemorySegment conn) {
        try {
            return (int) MH_TX_AVAILABLE.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA txAvailable error", t);
        }
    }

    public static int epollFd(MemorySegment conn) {
        try {
            return (int) MH_EPOLL_FD.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA epollFd error", t);
        }
    }

    public static int armCq(MemorySegment conn) {
        try {
            return (int) MH_ARM_CQ.invokeExact(conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA armCq error", t);
        }
    }

    public static MemorySegment selectorCreate() {
        ensureNativeAvailable();
        try {
            MemorySegment sel = (MemorySegment) MH_SELECTOR_CREATE.invokeExact();
            if (sel.equals(MemorySegment.NULL)) {
                throw new RdmaException("Failed to create RDMA epoll selector");
            }
            return sel;
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorCreate error", t);
        }
    }

    public static void selectorDestroy(MemorySegment selector) {
        if (selector == null || selector.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_SELECTOR_DESTROY.invokeExact(selector);
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorDestroy error", t);
        }
    }

    public static int selectorAdd(MemorySegment selector, MemorySegment conn, long tag) {
        try {
            return (int) MH_SELECTOR_ADD.invokeExact(selector, conn, tag);
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorAdd error", t);
        }
    }

    public static int selectorRemove(MemorySegment selector, MemorySegment conn) {
        try {
            return (int) MH_SELECTOR_REMOVE.invokeExact(selector, conn);
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorRemove error", t);
        }
    }

    public static int selectorWakeup(MemorySegment selector) {
        try {
            return (int) MH_SELECTOR_WAKEUP.invokeExact(selector);
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorWakeup error", t);
        }
    }

    public static int selectorPoll(MemorySegment selector, MemorySegment outTags, int maxEvents, int timeoutMs) {
        try {
            return (int) MH_SELECTOR_POLL.invokeExact(selector, outTags, maxEvents, timeoutMs);
        } catch (Throwable t) {
            throw new RdmaException("RDMA selectorPoll error", t);
        }
    }

}
