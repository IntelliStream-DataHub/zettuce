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
 * THREAD SAFETY (CL-1 / D1)
 * -------------------------
 * Each command allocates its own confined scratch Arena for request arguments
 * and the 32-byte `valkey_rdma_reply_t` descriptor. The C cluster engine deep-
 * copies the entire reply tree (or per-call error message) into a single
 * caller-owned heap block before releasing its mutex, and this client always
 * releases that block via `RdmaEngineNative.replyFree()` in a `finally` block.
 * As a result, a single `ValkeyRdmaClusterClient` instance may be safely shared
 * across concurrent platform or virtual threads while open (callers must ensure
 * `close()` does not overlap in-flight commands; concurrent close safety is
 * tracked separately).
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;


/**
 * Thread-safe Valkey Cluster RDMA client powered by C-side CRC16 slot routing and automatic {@code MOVED}/{@code ASK}
 * redirects.
 *
 * @since 8.0
 */
public final class ValkeyRdmaClusterClient implements AutoCloseable {

    private volatile MemorySegment clusterHandle;

    private volatile boolean closed;

    private ValkeyRdmaClusterClient(String seedEndpoints, RdmaConnectionOptions options) {
        Preconditions.notEmpty(seedEndpoints, "Seed endpoints must not be empty");
        Preconditions.notNull(options, "Options must not be null");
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
        return RdmaEngineNative.clusterNodeCount(requireHandle());
    }

    public void refreshSlots() {
        MemorySegment h = requireHandle();
        int rc = RdmaEngineNative.clusterRefreshSlots(h);
        if (rc != RdmaNative.OK) {
            throw new RdmaException("CLUSTER SLOTS refresh failed: " + RdmaEngineNative.clusterLastError(h));
        }
    }

    public String get(String key) {
        Preconditions.notNull(key, "Key must not be null");
        MemorySegment h = requireHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "GET", key }, "Cluster GET failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_NIL) {
                    return null;
                }
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new RdmaException("Cluster GET failed: " + RdmaEngineNative.readReplyError(replySlot));
                }
                if (type != RdmaEngineNative.REPLY_STRING) {
                    throw new RdmaException("Cluster GET failed: unexpected reply type " + type);
                }
                int len = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_LEN);
                MemorySegment ptr = replySlot.get(ValueLayout.ADDRESS, RdmaEngineNative.REPLY_OFF_PTR);
                return RdmaEngineNative.readString(ptr, len);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
    }

    public String set(String key, String value) {
        return set(key, value, 0L, RdmaEngineNative.SET_FLAG_NONE) ? "OK" : null;
    }

    public boolean set(String key, String value, long pxMs, int setFlags) {
        Preconditions.notNull(key, "Key must not be null");
        Preconditions.notNull(value, "Value must not be null");
        MemorySegment h = requireHandle();
        List<String> cmd = new ArrayList<>(6);
        cmd.add("SET");
        cmd.add(key);
        cmd.add(value);
        if (pxMs > 0) {
            cmd.add("PX");
            cmd.add(Long.toString(pxMs));
        }
        if (setFlags == RdmaEngineNative.SET_FLAG_NX) {
            cmd.add("NX");
        } else if (setFlags == RdmaEngineNative.SET_FLAG_XX) {
            cmd.add("XX");
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, cmd.toArray(new String[0]), "Cluster SET failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_NIL) {
                    return false;
                }
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new RdmaException("Cluster SET failed: " + RdmaEngineNative.readReplyError(replySlot));
                }
                return true;
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
    }

    public long del(String key) {
        Preconditions.notNull(key, "Key must not be null");
        MemorySegment h = requireHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "DEL", key }, "Cluster DEL failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new RdmaException("Cluster DEL failed: " + RdmaEngineNative.readReplyError(replySlot));
                }
                return replySlot.get(ValueLayout.JAVA_LONG, RdmaEngineNative.REPLY_OFF_INT);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
    }

    public long incrBy(String key, long delta) {
        Preconditions.notNull(key, "Key must not be null");
        MemorySegment h = requireHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, key, new String[] { "INCRBY", key, Long.toString(delta) },
                    "Cluster INCRBY failed");
            try {
                int type = replySlot.get(ValueLayout.JAVA_INT, RdmaEngineNative.REPLY_OFF_TYPE);
                if (type == RdmaEngineNative.REPLY_ERROR) {
                    throw new RdmaException("Cluster INCRBY failed: " + RdmaEngineNative.readReplyError(replySlot));
                }
                return replySlot.get(ValueLayout.JAVA_LONG, RdmaEngineNative.REPLY_OFF_INT);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
    }

    public Object execute(String routingKey, String... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        MemorySegment h = requireHandle();
        try (Arena a = Arena.ofConfined()) {
            MemorySegment replySlot = execIntoReply(a, h, routingKey, args, "Cluster exec failed");
            try {
                return RdmaEngineNative.decodeReply(replySlot, 0L, false);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
    }

    private static MemorySegment execIntoReply(Arena a, MemorySegment handle, String routingKey, String[] args,
            String errPrefix) {
        byte[] rkBytes = routingKey != null ? routingKey.getBytes(StandardCharsets.UTF_8) : null;
        byte[][] argBytes = new byte[args.length][];
        long totalBytes = rkBytes != null ? rkBytes.length : 0L;
        for (int i = 0; i < args.length; i++) {
            Preconditions.notNull(args[i], "Command argument must not be null");
            argBytes[i] = args[i].getBytes(StandardCharsets.UTF_8);
            totalBytes += argBytes[i].length;
        }

        MemorySegment buf = a.allocate(Math.max(1L, totalBytes));
        MemorySegment argvPtrs = a.allocate(ValueLayout.ADDRESS, args.length);
        MemorySegment argvLens = a.allocate(ValueLayout.JAVA_INT, args.length);
        MemorySegment replySlot = a.allocate(RdmaEngineNative.REPLY_SIZE);

        long offset = 0L;
        int rkLen = 0;
        MemorySegment rkSeg = MemorySegment.NULL;
        if (rkBytes != null && rkBytes.length > 0) {
            MemorySegment.copy(rkBytes, 0, buf, ValueLayout.JAVA_BYTE, 0L, rkBytes.length);
            rkSeg = buf.asSlice(0L, rkBytes.length);
            rkLen = rkBytes.length;
            offset = rkBytes.length;
        }

        for (int i = 0; i < args.length; i++) {
            byte[] b = argBytes[i];
            if (b.length > 0) {
                MemorySegment.copy(b, 0, buf, ValueLayout.JAVA_BYTE, offset, b.length);
            }
            argvPtrs.setAtIndex(ValueLayout.ADDRESS, i, b.length > 0 ? buf.asSlice(offset, b.length) : buf.asSlice(0L, 0L));
            argvLens.setAtIndex(ValueLayout.JAVA_INT, i, b.length);
            offset += b.length;
        }

        int rc = RdmaEngineNative.clusterExec(handle, rkSeg, rkLen, args.length, argvPtrs, argvLens, replySlot);
        if (rc != RdmaNative.OK) {
            try {
                String msg = RdmaEngineNative.readReplyError(replySlot);
                if (msg == null || msg.isEmpty()) {
                    msg = RdmaEngineNative.clusterLastError(handle);
                }
                throw new RdmaException(errPrefix + ": " + msg);
            } finally {
                RdmaEngineNative.replyFree(replySlot);
            }
        }
        return replySlot;
    }

    private MemorySegment requireHandle() {
        MemorySegment h = this.clusterHandle;
        if (closed || h == null) {
            throw new RdmaException("ValkeyRdmaClusterClient is closed");
        }
        return h;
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
        }
    }

}
