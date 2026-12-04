package ai.intellistream.zettuce;

import java.time.Duration;


/**
 * Configuration options for Valkey-over-RDMA connections.
 *
 * @since 8.0
 */
public final class RdmaConnectionOptions {

    public enum Transport {
        RDMA(0),
        TCP(1),
        AUTO(2),
        UNIX(3);

        private final int code;

        Transport(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }

        public static Transport fromCode(int code) {
            return switch (code) {
                case 1 -> TCP;
                case 2 -> AUTO;
                case 3 -> UNIX;
                default -> RDMA;
            };
        }
    }

    public enum RetryPolicy {
        NONE(0),
        SAFE_ONLY(1),
        ALWAYS(2);

        private final int code;

        RetryPolicy(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public static final int DEFAULT_RX_BUFFER_SIZE = 1024 * 1024;

    public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(5);

    public static final Duration DEFAULT_IO_TIMEOUT = Duration.ofSeconds(10);

    public static final int DEFAULT_SPIN_MICROS = 50;

    private final int rxBufferSize;

    private final Duration connectTimeout;

    private final Duration ioTimeout;

    private final boolean busyPoll;

    private final int spinMicros;

    private final String sourceAddress;

    private final Transport transport;

    private final int tcpFallbackPort;

    private final String username;

    private final String password;

    private final int database;

    private final int respVersion;

    private final String clientName;

    private final RetryPolicy retryPolicy;

    private final int maxRetries;

    private final Duration retryBackoff;

    private final int rdmaPortOffset;

    private final TlsOptions tlsOptions;

    private final CredentialsProvider credentialsProvider;

    private final ReadFrom readFrom;

    private final int connectionsPerNode;

    private final Duration topologyRefreshInterval;

    private final CommandListener commandListener;

    private RdmaConnectionOptions(Builder builder) {
        this.rxBufferSize = builder.rxBufferSize;
        this.connectTimeout = builder.connectTimeout;
        this.ioTimeout = builder.ioTimeout;
        this.busyPoll = builder.busyPoll;
        this.spinMicros = builder.spinMicros;
        this.sourceAddress = builder.sourceAddress;
        this.transport = builder.transport;
        this.tcpFallbackPort = builder.tcpFallbackPort;
        this.username = builder.username;
        this.password = builder.password;
        this.database = builder.database;
        this.respVersion = builder.respVersion;
        this.clientName = builder.clientName;
        this.retryPolicy = builder.retryPolicy;
        this.maxRetries = builder.maxRetries;
        this.retryBackoff = builder.retryBackoff;
        this.rdmaPortOffset = builder.rdmaPortOffset;
        this.tlsOptions = builder.tlsOptions;
        this.credentialsProvider = builder.credentialsProvider;
        this.readFrom = builder.readFrom;
        this.connectionsPerNode = builder.connectionsPerNode;
        this.topologyRefreshInterval = builder.topologyRefreshInterval;
        this.commandListener = builder.commandListener;
    }

    public static RdmaConnectionOptions defaults() {
        return builder().build();
    }

    public static RdmaConnectionOptions lowLatency() {
        return builder().busyPoll(true).spinMicros(200).build();
    }

    public static RdmaConnectionOptions tcp() {
        return builder().transport(Transport.TCP).build();
    }

    public static RdmaConnectionOptions auto(int tcpFallbackPort) {
        return builder().transport(Transport.AUTO).tcpFallbackPort(tcpFallbackPort).build();
    }

    public static RdmaConnectionOptions unix() {
        return builder().transport(Transport.UNIX).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getRxBufferSize() {
        return rxBufferSize;
    }

    public Duration getConnectTimeout() {
        return connectTimeout;
    }

    public Duration getIoTimeout() {
        return ioTimeout;
    }

    public boolean isBusyPoll() {
        return busyPoll;
    }

    public int getSpinMicros() {
        return spinMicros;
    }

    public String getSourceAddress() {
        return sourceAddress;
    }

    public Transport getTransport() {
        return transport;
    }

    public int getTcpFallbackPort() {
        return tcpFallbackPort;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public int getDatabase() {
        return database;
    }

    public int getRespVersion() {
        return respVersion;
    }

    public String getClientName() {
        return clientName;
    }

    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public Duration getRetryBackoff() {
        return retryBackoff;
    }

    public int getRdmaPortOffset() {
        return rdmaPortOffset;
    }

    public TlsOptions getTlsOptions() {
        return tlsOptions;
    }

    public CredentialsProvider getCredentialsProvider() {
        return credentialsProvider;
    }

    public ReadFrom getReadFrom() {
        return readFrom;
    }

    public int getConnectionsPerNode() {
        return connectionsPerNode;
    }

    public Duration getTopologyRefreshInterval() {
        return topologyRefreshInterval;
    }

    public CommandListener getCommandListener() {
        return commandListener;
    }

    /** Create a new {@link Builder} initialized with all settings from this options instance. */
    public Builder toBuilder() {
        Builder b = new Builder();
        b.rxBufferSize = this.rxBufferSize;
        b.connectTimeout = this.connectTimeout;
        b.ioTimeout = this.ioTimeout;
        b.busyPoll = this.busyPoll;
        b.spinMicros = this.spinMicros;
        b.sourceAddress = this.sourceAddress;
        b.transport = this.transport;
        b.tcpFallbackPort = this.tcpFallbackPort;
        b.username = this.username;
        b.password = this.password;
        b.database = this.database;
        b.respVersion = this.respVersion;
        b.clientName = this.clientName;
        b.retryPolicy = this.retryPolicy;
        b.maxRetries = this.maxRetries;
        b.retryBackoff = this.retryBackoff;
        b.rdmaPortOffset = this.rdmaPortOffset;
        b.tlsOptions = this.tlsOptions;
        b.credentialsProvider = this.credentialsProvider;
        b.readFrom = this.readFrom;
        b.connectionsPerNode = this.connectionsPerNode;
        b.topologyRefreshInterval = this.topologyRefreshInterval;
        b.commandListener = this.commandListener;
        return b;
    }

    public static final class Builder {

        private int rxBufferSize = DEFAULT_RX_BUFFER_SIZE;

        private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;

        private Duration ioTimeout = DEFAULT_IO_TIMEOUT;

        private boolean busyPoll = false;

        private int spinMicros = DEFAULT_SPIN_MICROS;

        private String sourceAddress = null;

        private Transport transport = Transport.RDMA;

        private int tcpFallbackPort = 0;

        private String username = null;

        private String password = null;

        private int database = 0;

        private int respVersion = 2;

        private String clientName = null;

        private RetryPolicy retryPolicy = RetryPolicy.SAFE_ONLY;

        private int maxRetries = 2;

        private Duration retryBackoff = Duration.ofMillis(5);

        private int rdmaPortOffset = 0;

        private TlsOptions tlsOptions = null;

        private CredentialsProvider credentialsProvider = null;

        private ReadFrom readFrom = ReadFrom.MASTER;

        private int connectionsPerNode = 1;

        private Duration topologyRefreshInterval = Duration.ZERO;

        private CommandListener commandListener = null;

        private Builder() {
        }

        public Builder rxBufferSize(int rxBufferSize) {
            Preconditions.isTrue(rxBufferSize >= 4096, "rxBufferSize must be at least 4096 bytes");
            this.rxBufferSize = rxBufferSize;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            Preconditions.notNull(connectTimeout, "connectTimeout must not be null");
            Preconditions.isTrue(!connectTimeout.isNegative(), "connectTimeout must not be negative");
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder ioTimeout(Duration ioTimeout) {
            Preconditions.notNull(ioTimeout, "ioTimeout must not be null");
            Preconditions.isTrue(!ioTimeout.isNegative(), "ioTimeout must not be negative");
            this.ioTimeout = ioTimeout;
            return this;
        }

        public Builder busyPoll(boolean busyPoll) {
            this.busyPoll = busyPoll;
            return this;
        }

        public Builder spinMicros(int spinMicros) {
            Preconditions.isTrue(spinMicros >= 0, "spinMicros must not be negative");
            this.spinMicros = spinMicros;
            return this;
        }

        public Builder sourceAddress(String sourceAddress) {
            this.sourceAddress = sourceAddress;
            return this;
        }

        public Builder transport(Transport transport) {
            Preconditions.notNull(transport, "transport must not be null");
            this.transport = transport;
            return this;
        }

        public Builder tcpFallbackPort(int tcpFallbackPort) {
            Preconditions.isTrue(tcpFallbackPort >= 0 && tcpFallbackPort <= 65535, "invalid tcpFallbackPort");
            this.tcpFallbackPort = tcpFallbackPort;
            return this;
        }

        public Builder auth(String password) {
            this.username = null;
            this.password = password;
            return this;
        }

        public Builder auth(String username, String password) {
            this.username = username;
            this.password = password;
            return this;
        }

        public Builder database(int database) {
            Preconditions.isTrue(database >= 0, "database must be non-negative");
            this.database = database;
            return this;
        }

        public Builder respVersion(int respVersion) {
            Preconditions.isTrue(respVersion == 2 || respVersion == 3, "respVersion must be 2 or 3");
            this.respVersion = respVersion;
            return this;
        }

        public Builder clientName(String clientName) {
            this.clientName = clientName;
            return this;
        }

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            Preconditions.notNull(retryPolicy, "retryPolicy must not be null");
            this.retryPolicy = retryPolicy;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            Preconditions.isTrue(maxRetries >= 0, "maxRetries must be non-negative");
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder retryBackoff(Duration retryBackoff) {
            Preconditions.notNull(retryBackoff, "retryBackoff must not be null");
            Preconditions.isTrue(!retryBackoff.isNegative(), "retryBackoff must not be negative");
            this.retryBackoff = retryBackoff;
            return this;
        }

        public Builder rdmaPortOffset(int rdmaPortOffset) {
            this.rdmaPortOffset = rdmaPortOffset;
            return this;
        }

        public Builder tls() {
            this.tlsOptions = TlsOptions.defaults();
            return this;
        }

        public Builder tls(TlsOptions tlsOptions) {
            this.tlsOptions = tlsOptions;
            return this;
        }

        public Builder credentialsProvider(CredentialsProvider credentialsProvider) {
            this.credentialsProvider = credentialsProvider;
            return this;
        }

        public Builder readFrom(ReadFrom readFrom) {
            Preconditions.notNull(readFrom, "readFrom must not be null");
            this.readFrom = readFrom;
            return this;
        }

        /** Configure per-node connection pool size (1..16, default 1) for Valkey Cluster clients. */
        public Builder connectionsPerNode(int connectionsPerNode) {
            Preconditions.isTrue(connectionsPerNode >= 1 && connectionsPerNode <= 16,
                    "connectionsPerNode must be between 1 and 16");
            this.connectionsPerNode = connectionsPerNode;
            return this;
        }

        /** Configure periodic background CLUSTER SLOTS refresh interval (Duration.ZERO disables). */
        public Builder topologyRefreshInterval(Duration topologyRefreshInterval) {
            Preconditions.notNull(topologyRefreshInterval, "topologyRefreshInterval must not be null");
            Preconditions.isTrue(!topologyRefreshInterval.isNegative(),
                    "topologyRefreshInterval must not be negative");
            this.topologyRefreshInterval = topologyRefreshInterval;
            return this;
        }

        /** Attach an optional {@link CommandListener} tracing/latency SPI (null disables with zero overhead). */
        public Builder commandListener(CommandListener commandListener) {
            this.commandListener = commandListener;
            return this;
        }

        public RdmaConnectionOptions build() {
            return new RdmaConnectionOptions(this);
        }

    }

}
