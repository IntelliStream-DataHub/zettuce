package ai.intellistream.zettuce;

/**
 * Immutable TLS / mTLS configuration for TCP connections in Zettuce.
 * <p>
 * When enabled, both the native C OpenSSL ({@code dlopen}) engine and the pure-Java JSSE fallback enforce TLS over TCP
 * and refuse cleartext downgrade to RDMA or Unix domain sockets.
 *
 * @since 1.0
 */
public final class TlsOptions {

    public enum VerifyMode {
        /** Verify certificate chain against trusted CA AND verify server hostname / IP SAN (default). */
        FULL(0),
        /** Verify certificate chain against trusted CA only; skip hostname / SAN verification. */
        CA_ONLY(1),
        /** Disable certificate verification (development / self-signed testing only). */
        NONE(2);

        private final int code;

        VerifyMode(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public enum TlsVersion {
        /** Default minimum protocol version (TLS 1.2). */
        DEFAULT(0),
        /** Require TLS 1.2 or higher. */
        TLS_1_2(0x0303),
        /** Require TLS 1.3 or higher. */
        TLS_1_3(0x0304);

        private final int code;

        TlsVersion(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    private final boolean enabled;

    private final VerifyMode verifyMode;

    private final TlsVersion minVersion;

    private final String caCertFile;

    private final String caCertDir;

    private final String clientCertFile;

    private final String clientKeyFile;

    private final String sniHost;

    private TlsOptions(Builder builder) {
        this.enabled = builder.enabled;
        this.verifyMode = builder.verifyMode;
        this.minVersion = builder.minVersion;
        this.caCertFile = builder.caCertFile;
        this.caCertDir = builder.caCertDir;
        this.clientCertFile = builder.clientCertFile;
        this.clientKeyFile = builder.clientKeyFile;
        this.sniHost = builder.sniHost;
    }

    public static TlsOptions defaults() {
        return builder().enabled(true).build();
    }

    public static TlsOptions disabled() {
        return builder().enabled(false).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public boolean isEnabled() {
        return enabled;
    }

    public VerifyMode getVerifyMode() {
        return verifyMode;
    }

    public TlsVersion getMinVersion() {
        return minVersion;
    }

    public String getCaCertFile() {
        return caCertFile;
    }

    public String getCaCertDir() {
        return caCertDir;
    }

    public String getClientCertFile() {
        return clientCertFile;
    }

    public String getClientKeyFile() {
        return clientKeyFile;
    }

    public String getSniHost() {
        return sniHost;
    }

    public static final class Builder {

        private boolean enabled = true;

        private VerifyMode verifyMode = VerifyMode.FULL;

        private TlsVersion minVersion = TlsVersion.DEFAULT;

        private String caCertFile = null;

        private String caCertDir = null;

        private String clientCertFile = null;

        private String clientKeyFile = null;

        private String sniHost = null;

        private Builder() {
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder verifyMode(VerifyMode verifyMode) {
            Preconditions.notNull(verifyMode, "verifyMode must not be null");
            this.verifyMode = verifyMode;
            return this;
        }

        public Builder minVersion(TlsVersion minVersion) {
            Preconditions.notNull(minVersion, "minVersion must not be null");
            this.minVersion = minVersion;
            return this;
        }

        public Builder caCertFile(String caCertFile) {
            this.caCertFile = caCertFile;
            return this;
        }

        public Builder caCertDir(String caCertDir) {
            this.caCertDir = caCertDir;
            return this;
        }

        public Builder clientCertFile(String clientCertFile) {
            this.clientCertFile = clientCertFile;
            return this;
        }

        /**
         * Path to the client private key PEM file for mTLS. Must be unencrypted; PKCS#8 ({@code BEGIN PRIVATE KEY})
         * and PKCS#1 RSA ({@code BEGIN RSA PRIVATE KEY}) are supported on both the native OpenSSL engine and the
         * pure-Java JSSE fallback (SEC1 {@code BEGIN EC PRIVATE KEY} is supported on the native OpenSSL engine).
         */
        public Builder clientKeyFile(String clientKeyFile) {
            this.clientKeyFile = clientKeyFile;
            return this;
        }

        public Builder clientCert(String clientCertFile, String clientKeyFile) {
            this.clientCertFile = clientCertFile;
            this.clientKeyFile = clientKeyFile;
            return this;
        }

        public Builder sniHost(String sniHost) {
            this.sniHost = sniHost;
            return this;
        }

        public TlsOptions build() {
            return new TlsOptions(this);
        }

    }

}
