/*-------------------------------------------------------------------------
 *
 * Zettuce.java
 *      Concise entry point for Zettuce-Java (Zero-Copy Lettuce over RDMA).
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.List;

/**
 * Ergonomic static factory for Zettuce-Java zero-copy Valkey-over-RDMA clients.
 */
public final class Zettuce {

    private Zettuce() {
    }

    public static boolean isAvailable() {
        return RdmaNative.isAvailable();
    }

    public static int keySlot(String key) {
        return ValkeyRdmaClusterClient.keySlot(key);
    }

    public static ValkeyRdmaConnection connect(String host, int port) {
        return ValkeyRdmaClient.create(host, port).connect();
    }

    public static ValkeyRdmaConnection connect(String host, int port, RdmaConnectionOptions options) {
        return ValkeyRdmaClient.create(host, port, options).connect();
    }

    public static ValkeyRdmaConnection connectLowLatency(String host, int port) {
        return ValkeyRdmaClient.create(host, port, RdmaConnectionOptions.lowLatency()).connect();
    }

    public static ValkeyRdmaConnection connectTcp(String host, int port) {
        return ValkeyRdmaClient.create(host, port, RdmaConnectionOptions.tcp()).connect();
    }

    public static ValkeyRdmaConnection connectAuto(String host, int rdmaPort, int tcpFallbackPort) {
        return ValkeyRdmaClient.create(host, rdmaPort, RdmaConnectionOptions.auto(tcpFallbackPort)).connect();
    }

    public static ValkeyRdmaConnection connectUnix(String socketPath) {
        return ValkeyRdmaClient.createUnix(socketPath).connect();
    }

    public static ValkeyRdmaConnection connectUnix(String socketPath, RdmaConnectionOptions options) {
        return ValkeyRdmaClient.createUnix(socketPath, options).connect();
    }

    public static ValkeyRdmaPool pool(String host, int port, int maxSize) {
        return ValkeyRdmaClient.create(host, port).createPool(maxSize);
    }

    public static ValkeyRdmaPool pool(String host, int port, int maxSize, RdmaConnectionOptions options) {
        return ValkeyRdmaClient.create(host, port, options).createPool(maxSize);
    }

    public static ValkeyRdmaPool boundedPool(String host, int port, int maxTotal, int maxIdle, Duration borrowTimeout,
            Duration idleTimeout, RdmaConnectionOptions options) {
        return new ValkeyRdmaPool(ValkeyRdmaClient.create(host, port, options), maxTotal, maxIdle, borrowTimeout, idleTimeout);
    }

    public static ValkeyRdmaClusterClient cluster(String seedHost, int seedPort) {
        return ValkeyRdmaClusterClient.connect(seedHost, seedPort);
    }

    public static ValkeyRdmaClusterClient cluster(String seedHost, int seedPort, RdmaConnectionOptions options) {
        return ValkeyRdmaClusterClient.connect(seedHost, seedPort, options);
    }

    public static ValkeyRdmaClusterClient clusterSeeds(String seedEndpoints, RdmaConnectionOptions options) {
        return ValkeyRdmaClusterClient.connectSeeds(seedEndpoints, options);
    }

    public static ValkeyRdmaPubSub pubsub(String host, int port) {
        return ValkeyRdmaPubSub.connect(host, port);
    }

    public static ValkeyRdmaSentinel.HostPort resolveMaster(String sentinelHost, int sentinelPort, String masterName,
            Duration timeout) {
        return ValkeyRdmaSentinel.resolveMaster(sentinelHost, sentinelPort, masterName, timeout);
    }

    public static ValkeyRdmaConnection connectMaster(List<ValkeyRdmaSentinel.HostPort> sentinels, String masterName,
            RdmaConnectionOptions options) {
        return ValkeyRdmaSentinel.connectMaster(sentinels, masterName, options);
    }

}
