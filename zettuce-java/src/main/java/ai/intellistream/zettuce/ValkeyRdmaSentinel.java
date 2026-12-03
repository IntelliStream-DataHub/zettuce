/*-------------------------------------------------------------------------
 *
 * ValkeyRdmaSentinel.java
 *      C-engine-backed Valkey Sentinel master discovery over RDMA via FFM.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.time.Duration;
import java.util.List;

/**
 * Resolves the active Valkey RDMA master from one or more Sentinel endpoints using the native C
 * {@code valkey_rdma_sentinel_get_master} implementation.
 */
public final class ValkeyRdmaSentinel {

    public record HostPort(String host, int port) {
    }

    private ValkeyRdmaSentinel() {
    }

    public static HostPort resolveMaster(String sentinelHost, int sentinelPort, String masterName, Duration timeout) {
        Preconditions.notEmpty(sentinelHost, "Sentinel host must not be empty");
        Preconditions.notEmpty(masterName, "Master name must not be empty");
        int timeoutMs = timeout != null ? Math.toIntExact(timeout.toMillis()) : 5000;

        try (Arena arena = Arena.ofConfined()) {
            MemorySegment outHost = arena.allocate(128);
            MemorySegment outPort = arena.allocate(ValueLayout.JAVA_INT);
            MemorySegment errBuf = arena.allocate(256);

            int rc = RdmaEngineNative.sentinelGetMaster(sentinelHost, sentinelPort, masterName, timeoutMs, outHost, 128,
                    outPort, errBuf, 256);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Sentinel lookup failed (" + sentinelHost + ":" + sentinelPort + ", master="
                        + masterName + "): " + errBuf.getString(0));
            }
            return new HostPort(outHost.getString(0), outPort.get(ValueLayout.JAVA_INT, 0));
        }
    }

    public static ValkeyRdmaConnection connectMaster(List<HostPort> sentinels, String masterName,
            RdmaConnectionOptions options) {
        Preconditions.isTrue(sentinels != null && !sentinels.isEmpty(), "Sentinels must not be empty");
        Throwable lastErr = null;
        for (HostPort s : sentinels) {
            try {
                HostPort master = resolveMaster(s.host(), s.port(), masterName, options.getConnectTimeout());
                return ValkeyRdmaClient.create(master.host(), master.port(), options).connect();
            } catch (Throwable t) {
                lastErr = t;
            }
        }
        throw new RdmaException("Failed to discover Valkey RDMA master '" + masterName + "' from sentinels", lastErr);
    }

}
