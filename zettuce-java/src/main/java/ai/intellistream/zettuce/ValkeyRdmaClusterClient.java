/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaClusterClient.java
 *      C-engine-backed Valkey Cluster client over RDMA via Java 25 FFM.
 *
 * BIG PICTURE
 * -----------
 * Wraps the native C cluster engine (valkey_rdma_cluster.c), which owns the
 * 16384-slot routing table, per-master RDMA connections, CRC16-CCITT hash-tag
 * computation, and automatic MOVED/ASK redirect handling in C.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;


/**
 * Standalone Valkey Cluster RDMA client powered by C-side CRC16 slot routing and automatic {@code MOVED}/{@code ASK} redirects.
 *
 * @since 8.0
 */
public final class ValkeyRdmaClusterClient implements AutoCloseable {

    private final Arena scratchArena;

    private MemorySegment clusterHandle;

    private MemorySegment argBuf;

    private MemorySegment argvPtrs;

    private MemorySegment argvLens;

    private final MemorySegment outPtr;

    private final MemorySegment outLen;

    private final MemorySegment outLong;

    private final MemorySegment replySlot;

    private volatile boolean closed;

    private ValkeyRdmaClusterClient(String seedEndpoints, RdmaConnectionOptions options) {
        Preconditions.notEmpty(seedEndpoints, "Seed endpoints must not be empty");
        Preconditions.notNull(options, "Options must not be null");
        this.scratchArena = Arena.ofShared();
        this.argBuf = scratchArena.allocate(64 * 1024);
        this.argvPtrs = scratchArena.allocate(ValueLayout.ADDRESS, 64);
        this.argvLens = scratchArena.allocate(ValueLayout.JAVA_INT, 64);
        this.outPtr = scratchArena.allocate(ValueLayout.ADDRESS);
        this.outLen = scratchArena.allocate(ValueLayout.JAVA_INT);
        this.outLong = scratchArena.allocate(ValueLayout.JAVA_LONG);
        this.replySlot = scratchArena.allocate(RdmaEngineNative.REPLY_SIZE);
        this.clusterHandle = RdmaEngineNative.clusterConnectSeeds(seedEndpoints, options);
    }

    public static ValkeyRdmaClusterClient connect(String seedHost, int seedPort) {
        return new ValkeyRdmaClusterClient(seedHost + ":" + seedPort, RdmaConnectionOptions.defaults());
    }

    public static ValkeyRdmaClusterClient connect(String seedHost, int seedPort, RdmaConnectionOptions options) {
        return new ValkeyRdmaClusterClient(seedHost + ":" + seedPort, options);
    }

    public static ValkeyRdmaClusterClient connectSeeds(String seedEndpoints, RdmaConnectionOptions options) {
        return new ValkeyRdmaClusterClient(seedEndpoints, options);
    }

    /**
     * Compute the Valkey Cluster hash slot (0..16383) via C CRC16-CCITT (or pure-Java fallback when native library is
     * unavailable), respecting {@code {hash-tag}}.
     */
    public static int keySlot(String key) {
        Preconditions.notNull(key, "Key must not be null");
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        if (!RdmaNative.isNativeAvailable()) {
            return keySlotJava(bytes);
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(Math.max(1, bytes.length));
            if (bytes.length > 0) {
                MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
            }
            return RdmaEngineNative.keySlot(seg, bytes.length);
        }
    }

    static int keySlotJava(byte[] key) {
        int start = 0;
        int end = key.length;
        for (int i = 0; i < key.length; i++) {
            if (key[i] == '{') {
                for (int j = i + 1; j < key.length; j++) {
                    if (key[j] == '}') {
                        if (j > i + 1) {
                            start = i + 1;
                            end = j;
                        }
                        break;
                    }
                }
                break;
            }
        }
        int crc = 0;
        for (int i = start; i < end; i++) {
            crc ^= (key[i] & 0xFF) << 8;
            for (int bit = 0; bit < 8; bit++) {
                if ((crc & 0x8000) != 0) {
                    crc = ((crc << 1) ^ 0x1021) & 0xFFFF;
                } else {
                    crc = (crc << 1) & 0xFFFF;
                }
            }
        }
        return crc & 0x3FFF;
    }

    public int nodeCount() {
        ensureOpen();
        return RdmaEngineNative.clusterNodeCount(clusterHandle);
    }

    public void refreshSlots() {
        ensureOpen();
        int rc = RdmaEngineNative.clusterRefreshSlots(clusterHandle);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("CLUSTER SLOTS refresh failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
    }

    public String get(String key) {
        ensureOpen();
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.clusterGet(clusterHandle, argBuf, kLen, outPtr, outLen);
        if (rc < 0) {
            throw new RdmaException("Cluster GET failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
        if (rc == 0) {
            return null;
        }
        return RdmaEngineNative.readString(outPtr.get(ValueLayout.ADDRESS, 0), outLen.get(ValueLayout.JAVA_INT, 0));
    }

    public String set(String key, String value) {
        return set(key, value, 0L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public boolean set(String key, String value, long pxMs, int setFlags) {
        ensureOpen();
        int kLen = writeArgString(0, key);
        int vLen = writeArgString(kLen, value);
        int rc = RdmaEngineNative.clusterSet(clusterHandle, argBuf, kLen, argBuf.asSlice(kLen, vLen), vLen, pxMs, setFlags);
        if (rc < 0) {
            throw new RdmaException("Cluster SET failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
        return rc == 1;
    }

    public long del(String key) {
        ensureOpen();
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.clusterDel(clusterHandle, argBuf, kLen);
        if (rc < 0) {
            throw new RdmaException("Cluster DEL failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
        return rc;
    }

    public long incrBy(String key, long delta) {
        ensureOpen();
        int kLen = writeArgString(0, key);
        int rc = RdmaEngineNative.clusterIncrBy(clusterHandle, argBuf, kLen, delta, outLong);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("Cluster INCRBY failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
        return outLong.get(ValueLayout.JAVA_LONG, 0);
    }

    public Object execute(String routingKey, String... args) {
        ensureOpen();
        Preconditions.notEmpty(args, "Args must not be empty");
        ensureArgvCapacity(args.length);

        int rkLen = routingKey != null ? writeArgString(0, routingKey) : 0;
        int offset = rkLen;
        for (int i = 0; i < args.length; i++) {
            int len = writeArgString(offset, args[i]);
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, argBuf.asSlice(offset, len));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, len);
            offset += len;
        }

        MemorySegment rkSeg = rkLen > 0 ? argBuf.asSlice(0, rkLen) : MemorySegment.NULL;
        int rc = RdmaEngineNative.clusterExec(clusterHandle, rkSeg, rkLen, args.length, argvPtrs, argvLens, replySlot);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("Cluster exec failed: " + RdmaEngineNative.clusterLastError(clusterHandle));
        }
        return RdmaEngineNative.decodeReply(replySlot, 0L, false);
    }

    private int writeArgString(int offset, String s) {
        int len = s.length();
        int utf8Len = RdmaRespCodec.utf8Length(s);
        if (argBuf.byteSize() < offset + utf8Len) {
            long ncap = Math.max((long) (offset + utf8Len), argBuf.byteSize() * 2);
            MemorySegment grown = scratchArena.allocate(ncap);
            MemorySegment.copy(argBuf, 0, grown, 0, argBuf.byteSize());
            argBuf = grown;
        }
        if (utf8Len == len) {
            for (int i = 0; i < len; i++) {
                argBuf.set(ValueLayout.JAVA_BYTE, offset + i, (byte) s.charAt(i));
            }
        } else {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            MemorySegment.copy(bytes, 0, argBuf, ValueLayout.JAVA_BYTE, offset, bytes.length);
        }
        return utf8Len;
    }

    private void ensureArgvCapacity(int argc) {
        if (argvLens.byteSize() / 4 < argc) {
            int ncap = Math.max(argc, (int) (argvLens.byteSize() / 4) * 2);
            argvPtrs = scratchArena.allocate(ValueLayout.ADDRESS, ncap);
            argvLens = scratchArena.allocate(ValueLayout.JAVA_INT, ncap);
        }
    }

    private void ensureOpen() {
        if (closed || clusterHandle == null) {
            throw new RdmaException("ValkeyRdmaClusterClient is closed");
        }
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            MemorySegment h = this.clusterHandle;
            this.clusterHandle = null;
            if (h != null) {
                RdmaEngineNative.clusterClose(h);
            }
            scratchArena.close();
        }
    }

}
