/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaPubSub.java
 *      C-engine-backed Valkey Pub/Sub subscriber & publisher over RDMA.
 *
 * LIFECYCLE & CONCURRENT CLOSE SAFETY (LC-1)
 * ------------------------------------------
 * Every native call increments `inFlight` and holds an in-flight lease on the
 * underlying `ValkeyRdmaConnection`. Calling `close()` from another thread
 * while `poll()` is blocked marks this instance closing, triggers
 * `connection.close()` (which interrupts the C engine socket/eventfd to wake
 * `poll()` immediately), and defers closing `scratchArena` and freeing the C
 * engine handle until the active `poll()` call has returned.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;


/**
 * Netty-free Valkey-over-RDMA Pub/Sub connection backed by the C {@code valkey_rdma_pubsub_*} engine via Java 25 FFM.
 *
 * @since 8.0
 */
public final class ValkeyRdmaPubSub implements AutoCloseable {

    public record PubSubMessage(int kind, String pattern, String channel, String payload, long subscriptionCount) {

        public boolean isMessage() {
            return kind == RdmaEngineNative.PUBSUB_MESSAGE || kind == RdmaEngineNative.PUBSUB_PMESSAGE
                    || kind == RdmaEngineNative.PUBSUB_SMESSAGE;
        }

    }

    private final Object lifecycleLock = new Object();

    private final ValkeyRdmaConnection connection;

    private final Arena scratchArena;

    private final MemorySegment msgStruct;

    private final MemorySegment outLong;

    private int inFlight;

    private boolean closing;

    private boolean destroyed;

    private final java.util.Set<String> channels = new java.util.LinkedHashSet<>();

    private final java.util.Set<String> patterns = new java.util.LinkedHashSet<>();

    private final java.util.Set<String> shardChannels = new java.util.LinkedHashSet<>();

    private ValkeyRdmaPubSub(ValkeyRdmaConnection connection) {
        this.connection = connection;
        this.scratchArena = Arena.ofShared();
        this.msgStruct = scratchArena.allocate(RdmaEngineNative.PUBSUB_MSG_SIZE);
        this.outLong = scratchArena.allocate(ValueLayout.JAVA_LONG);
    }

    public static ValkeyRdmaPubSub connect(String host, int port) {
        return new ValkeyRdmaPubSub(ValkeyRdmaClient.create(host, port).connect());
    }

    public static ValkeyRdmaPubSub connect(String host, int port, RdmaConnectionOptions options) {
        return new ValkeyRdmaPubSub(ValkeyRdmaClient.create(host, port, options).connect());
    }

    private void beginCall() {
        synchronized (lifecycleLock) {
            if (closing || destroyed) {
                throw new RdmaException("ValkeyRdmaPubSub is closed");
            }
            inFlight++;
        }
    }

    private void endCall() {
        boolean shouldDestroy = false;
        synchronized (lifecycleLock) {
            inFlight--;
            if (closing && inFlight == 0 && !destroyed) {
                destroyed = true;
                shouldDestroy = true;
            }
        }
        if (shouldDestroy) {
            scratchArena.close();
        }
    }

    public void subscribe(String channel) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = channel.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubSubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("SUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                channels.add(channel);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public void psubscribe(String pattern) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = pattern.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubPsubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("PSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                patterns.add(pattern);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public void unsubscribe(String channel) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = channel.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubUnsubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("UNSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                channels.remove(channel);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public void punsubscribe(String pattern) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = pattern.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubPunsubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("PUNSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                patterns.remove(pattern);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public void ssubscribe(String shardChannel) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = shardChannel.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubSsubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("SSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                shardChannels.add(shardChannel);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public void sunsubscribe(String shardChannel) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] bytes = shardChannel.getBytes(StandardCharsets.UTF_8);
                MemorySegment seg = a.allocate(Math.max(1, bytes.length));
                if (bytes.length > 0) MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
                int rc = RdmaEngineNative.pubsubSunsubscribe(eng, seg, bytes.length);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("SUNSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(eng));
                }
                shardChannels.remove(shardChannel);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    public long spublish(String shardChannel, String payload) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] chBytes = shardChannel.getBytes(StandardCharsets.UTF_8);
                byte[] pBytes = payload.getBytes(StandardCharsets.UTF_8);
                MemorySegment chSeg = a.allocate(Math.max(1, chBytes.length));
                MemorySegment pSeg = a.allocate(Math.max(1, pBytes.length));
                if (chBytes.length > 0) MemorySegment.copy(chBytes, 0, chSeg, ValueLayout.JAVA_BYTE, 0, chBytes.length);
                if (pBytes.length > 0) MemorySegment.copy(pBytes, 0, pSeg, ValueLayout.JAVA_BYTE, 0, pBytes.length);
                int rc = RdmaEngineNative.pubsubSpublish(eng, chSeg, chBytes.length, pSeg, pBytes.length, outLong);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("SPUBLISH failed: " + RdmaEngineNative.engineLastError(eng));
                }
                return outLong.get(ValueLayout.JAVA_LONG, 0);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    /** Reconnect the underlying transport and re-subscribe all tracked channels, patterns, and shard channels. */
    public void reconnectAndResubscribe() {
        beginCall();
        try {
            connection.reconnect();
            for (String ch : java.util.List.copyOf(channels)) {
                subscribe(ch);
            }
            for (String pat : java.util.List.copyOf(patterns)) {
                psubscribe(pat);
            }
            for (String sch : java.util.List.copyOf(shardChannels)) {
                ssubscribe(sch);
            }
        } finally {
            endCall();
        }
    }

    public long publish(String channel, String payload) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try (Arena a = Arena.ofConfined()) {
                byte[] chBytes = channel.getBytes(StandardCharsets.UTF_8);
                byte[] pBytes = payload.getBytes(StandardCharsets.UTF_8);
                MemorySegment chSeg = a.allocate(Math.max(1, chBytes.length));
                MemorySegment pSeg = a.allocate(Math.max(1, pBytes.length));
                if (chBytes.length > 0) {
                    MemorySegment.copy(chBytes, 0, chSeg, ValueLayout.JAVA_BYTE, 0, chBytes.length);
                }
                if (pBytes.length > 0) {
                    MemorySegment.copy(pBytes, 0, pSeg, ValueLayout.JAVA_BYTE, 0, pBytes.length);
                }
                int rc = RdmaEngineNative.pubsubPublish(eng, chSeg, chBytes.length, pSeg, pBytes.length, outLong);
                if (rc != RdmaNative.OK) {
                    throw new RdmaException("PUBLISH failed: " + RdmaEngineNative.engineLastError(eng));
                }
                return outLong.get(ValueLayout.JAVA_LONG, 0);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    /**
     * Poll for the next Pub/Sub message up to {@code timeoutMs}. Returns {@code null} on timeout.
     */
    public PubSubMessage poll(int timeoutMs) {
        beginCall();
        try {
            MemorySegment eng = connection.acquireNativeHandle();
            try {
                int rc = RdmaEngineNative.pubsubPoll(eng, timeoutMs, msgStruct);
                if (rc == 0) {
                    return null;
                }
                if (rc < 0) {
                    throw new RdmaException("PubSub poll failed: " + RdmaEngineNative.engineLastError(eng));
                }

                int kind = msgStruct.get(ValueLayout.JAVA_INT, RdmaEngineNative.PS_OFF_KIND);
                int chLen = msgStruct.get(ValueLayout.JAVA_INT, RdmaEngineNative.PS_OFF_CH_LEN);
                int patLen = msgStruct.get(ValueLayout.JAVA_INT, RdmaEngineNative.PS_OFF_PAT_LEN);
                int payLen = msgStruct.get(ValueLayout.JAVA_INT, RdmaEngineNative.PS_OFF_PAY_LEN);
                MemorySegment chPtr = msgStruct.get(ValueLayout.ADDRESS, RdmaEngineNative.PS_OFF_CH_PTR);
                MemorySegment patPtr = msgStruct.get(ValueLayout.ADDRESS, RdmaEngineNative.PS_OFF_PAT_PTR);
                MemorySegment payPtr = msgStruct.get(ValueLayout.ADDRESS, RdmaEngineNative.PS_OFF_PAY_PTR);
                long subCnt = msgStruct.get(ValueLayout.JAVA_LONG, RdmaEngineNative.PS_OFF_SUB_CNT);

                String ch = chLen > 0 ? RdmaEngineNative.readString(chPtr, chLen) : null;
                String pat = patLen > 0 ? RdmaEngineNative.readString(patPtr, patLen) : null;
                String pay = payLen > 0 ? RdmaEngineNative.readString(payPtr, payLen) : null;
                return new PubSubMessage(kind, pat, ch, pay, subCnt);
            } finally {
                connection.releaseNativeHandle();
            }
        } finally {
            endCall();
        }
    }

    @Override
    public void close() {
        boolean shouldDestroy = false;
        synchronized (lifecycleLock) {
            if (closing) {
                return;
            }
            closing = true;
            if (inFlight == 0 && !destroyed) {
                destroyed = true;
                shouldDestroy = true;
            }
        }
        /* Always close/interrupt the underlying connection to wake any blocked poll(). */
        connection.close();
        if (shouldDestroy) {
            scratchArena.close();
        }
    }

}
