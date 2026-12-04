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
        return resolveMaster(sentinelHost, sentinelPort, masterName, timeout, RdmaConnectionOptions.Transport.AUTO, null, null);
    }

    public static HostPort resolveMaster(String sentinelHost, int sentinelPort, String masterName, Duration timeout,
            String username, String password) {
        return resolveMaster(sentinelHost, sentinelPort, masterName, timeout, RdmaConnectionOptions.Transport.AUTO, username,
                password);
    }

    public static HostPort resolveMaster(String sentinelHost, int sentinelPort, String masterName, Duration timeout,
            RdmaConnectionOptions.Transport transport, String username, String password) {
        return resolveMaster(sentinelHost, sentinelPort, masterName, timeout, transport, username, password, null, null);
    }

    public static HostPort resolveMaster(String sentinelHost, int sentinelPort, String masterName, Duration timeout,
            RdmaConnectionOptions.Transport transport, String username, String password, TlsOptions tls,
            CredentialsProvider credentialsProvider) {
        Preconditions.notEmpty(sentinelHost, "Sentinel host must not be empty");
        Preconditions.notEmpty(masterName, "Master name must not be empty");
        int timeoutMs = timeout != null ? Math.toIntExact(timeout.toMillis()) : 5000;
        RdmaConnectionOptions.Transport effectiveTransport = transport != null ? transport
                : RdmaConnectionOptions.Transport.AUTO;

        try (Arena arena = Arena.ofConfined()) {
            MemorySegment outHost = arena.allocate(128);
            MemorySegment outPort = arena.allocate(ValueLayout.JAVA_INT);
            MemorySegment errBuf = arena.allocate(256);

            int rc = (tls != null && tls.isEnabled()) || credentialsProvider != null
                    ? RdmaEngineNative.sentinelGetMasterTls(sentinelHost, sentinelPort, masterName, timeoutMs,
                            effectiveTransport.code(), username, password, tls, credentialsProvider, outHost, 128, outPort,
                            errBuf, 256)
                    : RdmaEngineNative.sentinelGetMasterEx(sentinelHost, sentinelPort, masterName, timeoutMs,
                            effectiveTransport.code(), username, password, outHost, 128, outPort, errBuf, 256);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Sentinel lookup failed (" + sentinelHost + ":" + sentinelPort + ", master="
                        + masterName + "): " + errBuf.getString(0));
            }
            return new HostPort(outHost.getString(0), outPort.get(ValueLayout.JAVA_INT, 0));
        }
    }

    public static List<HostPort> resolveReplicas(String sentinelHost, int sentinelPort, String masterName, Duration timeout,
            RdmaConnectionOptions.Transport transport, String username, String password, TlsOptions tls,
            CredentialsProvider credentialsProvider) {
        Preconditions.notEmpty(sentinelHost, "Sentinel host must not be empty");
        Preconditions.notEmpty(masterName, "Master name must not be empty");
        int timeoutMs = timeout != null ? Math.toIntExact(timeout.toMillis()) : 5000;
        RdmaConnectionOptions.Transport effectiveTransport = transport != null ? transport
                : RdmaConnectionOptions.Transport.AUTO;
        try (Arena arena = Arena.ofConfined()) {
            int maxReps = 64;
            MemorySegment outReps = arena.allocate(RdmaEngineNative.ENDPOINT_SIZE * maxReps, 8L);
            MemorySegment errBuf = arena.allocate(256);
            int cnt = RdmaEngineNative.sentinelGetReplicasTls(sentinelHost, sentinelPort, masterName, timeoutMs,
                    effectiveTransport.code(), username, password, tls, credentialsProvider, outReps, maxReps, errBuf, 256);
            if (cnt < 0) {
                throw new RdmaException("Sentinel replicas lookup failed (" + sentinelHost + ":" + sentinelPort + ", master="
                        + masterName + "): " + errBuf.getString(0));
            }
            java.util.ArrayList<HostPort> list = new java.util.ArrayList<>(cnt);
            for (int i = 0; i < cnt; i++) {
                long off = i * RdmaEngineNative.ENDPOINT_SIZE;
                list.add(new HostPort(outReps.getString(off + RdmaEngineNative.EP_OFF_HOST),
                        outReps.get(ValueLayout.JAVA_INT, off + RdmaEngineNative.EP_OFF_PORT)));
            }
            return list;
        }
    }

    public static ValkeyRdmaConnection connectMaster(List<HostPort> sentinels, String masterName,
            RdmaConnectionOptions options) {
        return connectMaster(sentinels, masterName, options, null, null, null, null);
    }

    public static ValkeyRdmaConnection connectMaster(List<HostPort> sentinels, String masterName,
            RdmaConnectionOptions options, String sentinelUsername, String sentinelPassword) {
        return connectMaster(sentinels, masterName, options, sentinelUsername, sentinelPassword, null, null);
    }

    public static ValkeyRdmaConnection connectMaster(List<HostPort> sentinels, String masterName,
            RdmaConnectionOptions options, String sentinelUsername, String sentinelPassword, TlsOptions sentinelTls,
            CredentialsProvider sentinelCredentialsProvider) {
        Preconditions.isTrue(sentinels != null && !sentinels.isEmpty(), "Sentinels must not be empty");
        RdmaConnectionOptions opts = options != null ? options : RdmaConnectionOptions.defaults();
        TlsOptions effectiveTls = sentinelTls != null ? sentinelTls : opts.getTlsOptions();
        RdmaConnectionOptions.Transport sentinelTransport = opts.getTransport() == RdmaConnectionOptions.Transport.RDMA
                ? RdmaConnectionOptions.Transport.AUTO
                : opts.getTransport();
        Throwable lastErr = null;
        for (HostPort s : sentinels) {
            try {
                HostPort master = resolveMaster(s.host(), s.port(), masterName, opts.getConnectTimeout(), sentinelTransport,
                        sentinelUsername, sentinelPassword, effectiveTls, sentinelCredentialsProvider);
                return ValkeyRdmaClient.create(master.host(), master.port(), opts).connect();
            } catch (Throwable t) {
                lastErr = t;
            }
        }
        throw new RdmaException("Failed to discover Valkey RDMA master '" + masterName + "' from sentinels", lastErr);
    }

}
