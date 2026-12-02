package io.zettuce;

import java.time.Duration;


/**
 * Configuration options for Valkey-over-RDMA connections.
 *
 * @since 8.0
 */
public final class RdmaConnectionOptions {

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

    private RdmaConnectionOptions(Builder builder) {
        this.rxBufferSize = builder.rxBufferSize;
        this.connectTimeout = builder.connectTimeout;
        this.ioTimeout = builder.ioTimeout;
        this.busyPoll = builder.busyPoll;
        this.spinMicros = builder.spinMicros;
        this.sourceAddress = builder.sourceAddress;
    }

    public static RdmaConnectionOptions defaults() {
        return builder().build();
    }

    public static RdmaConnectionOptions lowLatency() {
        return builder().busyPoll(true).spinMicros(200).build();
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

    public static final class Builder {

        private int rxBufferSize = DEFAULT_RX_BUFFER_SIZE;

        private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;

        private Duration ioTimeout = DEFAULT_IO_TIMEOUT;

        private boolean busyPoll = false;

        private int spinMicros = DEFAULT_SPIN_MICROS;

        private String sourceAddress = null;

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

        public RdmaConnectionOptions build() {
            return new RdmaConnectionOptions(this);
        }

    }

}
