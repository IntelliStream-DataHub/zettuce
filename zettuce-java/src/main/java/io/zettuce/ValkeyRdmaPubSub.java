/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaPubSub.java
 *      C-engine-backed Valkey Pub/Sub subscriber & publisher over RDMA.
 *
 *-------------------------------------------------------------------------
 */
package io.zettuce;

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
            return kind == RdmaEngineNative.PUBSUB_MESSAGE || kind == RdmaEngineNative.PUBSUB_PMESSAGE;
        }

    }

    private final ValkeyRdmaConnection connection;

    private final Arena scratchArena;

    private final MemorySegment msgStruct;

    private final MemorySegment outLong;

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

    public void subscribe(String channel) {
        byte[] bytes = channel.getBytes(StandardCharsets.UTF_8);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(bytes.length);
            MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
            int rc = RdmaEngineNative.pubsubSubscribe(connection.nativeHandle(), seg, bytes.length);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("SUBSCRIBE failed: " + RdmaEngineNative.engineLastError(connection.nativeHandle()));
            }
        }
    }

    public void psubscribe(String pattern) {
        byte[] bytes = pattern.getBytes(StandardCharsets.UTF_8);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(bytes.length);
            MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
            int rc = RdmaEngineNative.pubsubPsubscribe(connection.nativeHandle(), seg, bytes.length);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("PSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(connection.nativeHandle()));
            }
        }
    }

    public void unsubscribe(String channel) {
        byte[] bytes = channel.getBytes(StandardCharsets.UTF_8);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(bytes.length);
            MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, 0, bytes.length);
            int rc = RdmaEngineNative.pubsubUnsubscribe(connection.nativeHandle(), seg, bytes.length);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("UNSUBSCRIBE failed: " + RdmaEngineNative.engineLastError(connection.nativeHandle()));
            }
        }
    }

    public long publish(String channel, String payload) {
        byte[] chBytes = channel.getBytes(StandardCharsets.UTF_8);
        byte[] pBytes = payload.getBytes(StandardCharsets.UTF_8);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment chSeg = a.allocate(Math.max(1, chBytes.length));
            MemorySegment pSeg = a.allocate(Math.max(1, pBytes.length));
            if (chBytes.length > 0) {
                MemorySegment.copy(chBytes, 0, chSeg, ValueLayout.JAVA_BYTE, 0, chBytes.length);
            }
            if (pBytes.length > 0) {
                MemorySegment.copy(pBytes, 0, pSeg, ValueLayout.JAVA_BYTE, 0, pBytes.length);
            }
            int rc = RdmaEngineNative.pubsubPublish(connection.nativeHandle(), chSeg, chBytes.length, pSeg, pBytes.length,
                    outLong);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("PUBLISH failed: " + RdmaEngineNative.engineLastError(connection.nativeHandle()));
            }
            return outLong.get(ValueLayout.JAVA_LONG, 0);
        }
    }

    /**
     * Poll for the next Pub/Sub message up to {@code timeoutMs}. Returns {@code null} on timeout.
     */
    public PubSubMessage poll(int timeoutMs) {
        int rc = RdmaEngineNative.pubsubPoll(connection.nativeHandle(), timeoutMs, msgStruct);
        if (rc == 0) {
            return null;
        }
        if (rc < 0) {
            throw new RdmaException("PubSub poll failed: " + RdmaEngineNative.engineLastError(connection.nativeHandle()));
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
    }

    @Override
    public void close() {
        connection.close();
        scratchArena.close();
    }

}
