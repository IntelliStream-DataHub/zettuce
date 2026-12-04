package ai.intellistream.zettuce;


/**
 * Standalone entry point for creating C-engine-backed Valkey-over-RDMA connections ({@link ValkeyRdmaConnection}) and lock-free
 * connection pools ({@link ValkeyRdmaPool}) with zero Netty or Lettuce command-layer overhead.
 *
 * @since 8.0
 */
public final class ValkeyRdmaClient {

    private final String host;

    private final int port;

    private final RdmaConnectionOptions options;

    private ValkeyRdmaClient(String host, int port, RdmaConnectionOptions options) {
        Preconditions.notEmpty(host, "Host must not be empty");
        Preconditions.notNull(options, "Options must not be null");
        boolean isUnix = options.getTransport() == RdmaConnectionOptions.Transport.UNIX
                || host.startsWith("/") || host.startsWith("unix://");
        Preconditions.isTrue(isUnix || (port > 0 && port <= 65535), "Port must be between 1 and 65535");
        this.host = host;
        this.port = isUnix ? 0 : port;
        this.options = options;
    }

    public static ValkeyRdmaClient create(String host, int port) {
        return new ValkeyRdmaClient(host, port, RdmaConnectionOptions.defaults());
    }

    public static ValkeyRdmaClient create(String host, int port, RdmaConnectionOptions options) {
        return new ValkeyRdmaClient(host, port, options);
    }

    public static ValkeyRdmaClient createUnix(String socketPath) {
        return new ValkeyRdmaClient(socketPath, 0, RdmaConnectionOptions.unix());
    }

    public static ValkeyRdmaClient createUnix(String socketPath, RdmaConnectionOptions options) {
        return new ValkeyRdmaClient(socketPath, 0, options);
    }

    public static boolean isNativeAvailable() {
        return RdmaNative.isNativeAvailable();
    }

    public static boolean isRdmaAvailable() {
        return RdmaNative.isRdmaAvailable();
    }

    public static boolean isAvailable() {
        return RdmaNative.isAvailable();
    }

    public static boolean isTlsAvailable() {
        if (RdmaNative.isNativeAvailable() && !Boolean.getBoolean("zettuce.force.java.fallback")) {
            return RdmaEngineNative.tlsIsAvailable();
        }
        return true;
    }

    public ValkeyRdmaConnection connect() {
        return new ValkeyRdmaConnection(host, port, options);
    }

    public ValkeyRdmaConnection connect(RdmaConnectionOptions customOptions) {
        return new ValkeyRdmaConnection(host, port, customOptions);
    }

    public ValkeyRdmaPool createPool(int maxIdle) {
        return new ValkeyRdmaPool(this, maxIdle);
    }

}
