package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.CommandListener;
import ai.intellistream.zettuce.RdmaConnectionOptions;
import ai.intellistream.zettuce.TlsOptions;
import io.micronaut.context.annotation.ConfigurationProperties;
import java.time.Duration;

/**
 * Micronaut {@code @ConfigurationProperties("zettuce")} configuration binding for Zettuce.
 *
 * @since 1.0
 */
@ConfigurationProperties("zettuce")
public class ZettuceConfiguration {

    private String host = "127.0.0.1";
    private int port = 6379;
    private RdmaConnectionOptions.Transport transport = RdmaConnectionOptions.Transport.AUTO;
    private int tcpFallbackPort = 0;
    private int poolMaxSize = 16;
    private Duration connectTimeout = Duration.ofSeconds(5);
    private Duration ioTimeout = Duration.ofSeconds(5);
    private String username;
    private String password;
    private int database = 0;
    private int respVersion = 2;
    private String clientName;
    private boolean busyPoll = false;
    private String cacheKeyPrefix = "zettuce:cache";
    private Duration cacheTtl;
    private String cacheDeserializationFilter = ZettuceSyncCache.DEFAULT_DESERIALIZATION_FILTER;
    private Tls tls = new Tls();

    @ConfigurationProperties("tls")
    public static class Tls {
        private boolean enabled = false;
        private String caCertFile;
        private String clientCertFile;
        private String clientKeyFile;
        private String sniHost;
        private TlsOptions.VerifyMode verifyMode = TlsOptions.VerifyMode.FULL;
        private TlsOptions.TlsVersion minVersion = TlsOptions.TlsVersion.TLS_1_2;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getCaCertFile() { return caCertFile; }
        public void setCaCertFile(String caCertFile) { this.caCertFile = caCertFile; }
        public String getClientCertFile() { return clientCertFile; }
        public void setClientCertFile(String clientCertFile) { this.clientCertFile = clientCertFile; }
        public String getClientKeyFile() { return clientKeyFile; }
        public void setClientKeyFile(String clientKeyFile) { this.clientKeyFile = clientKeyFile; }
        public String getSniHost() { return sniHost; }
        public void setSniHost(String sniHost) { this.sniHost = sniHost; }
        public TlsOptions.VerifyMode getVerifyMode() { return verifyMode; }
        public void setVerifyMode(TlsOptions.VerifyMode verifyMode) { this.verifyMode = verifyMode; }
        public TlsOptions.TlsVersion getMinVersion() { return minVersion; }
        public void setMinVersion(TlsOptions.TlsVersion minVersion) { this.minVersion = minVersion; }
    }

    public RdmaConnectionOptions toConnectionOptions() {
        return toConnectionOptions(null);
    }

    public RdmaConnectionOptions toConnectionOptions(CommandListener commandListener) {
        RdmaConnectionOptions.Builder b = RdmaConnectionOptions.builder()
                .transport(transport)
                .tcpFallbackPort(tcpFallbackPort)
                .connectTimeout(connectTimeout)
                .ioTimeout(ioTimeout)
                .database(database)
                .respVersion(respVersion)
                .busyPoll(busyPoll);
        if (commandListener != null) {
            b.commandListener(commandListener);
        }
        if (password != null && !password.isEmpty()) {
            if (username != null && !username.isEmpty()) {
                b.auth(username, password);
            } else {
                b.auth(password);
            }
        }
        if (clientName != null && !clientName.isEmpty()) {
            b.clientName(clientName);
        }
        if (tls != null && tls.isEnabled()) {
            TlsOptions.Builder tb = TlsOptions.builder()
                    .enabled(true)
                    .verifyMode(tls.getVerifyMode())
                    .minVersion(tls.getMinVersion());
            if (tls.getCaCertFile() != null) tb.caCertFile(tls.getCaCertFile());
            if (tls.getClientCertFile() != null) tb.clientCertFile(tls.getClientCertFile());
            if (tls.getClientKeyFile() != null) tb.clientKeyFile(tls.getClientKeyFile());
            if (tls.getSniHost() != null) tb.sniHost(tls.getSniHost());
            b.tls(tb.build());
        }
        return b.build();
    }

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public RdmaConnectionOptions.Transport getTransport() { return transport; }
    public void setTransport(RdmaConnectionOptions.Transport transport) { this.transport = transport; }
    public int getTcpFallbackPort() { return tcpFallbackPort; }
    public void setTcpFallbackPort(int tcpFallbackPort) { this.tcpFallbackPort = tcpFallbackPort; }
    public int getPoolMaxSize() { return poolMaxSize; }
    public void setPoolMaxSize(int poolMaxSize) { this.poolMaxSize = poolMaxSize; }
    public Duration getConnectTimeout() { return connectTimeout; }
    public void setConnectTimeout(Duration connectTimeout) { this.connectTimeout = connectTimeout; }
    public Duration getIoTimeout() { return ioTimeout; }
    public void setIoTimeout(Duration ioTimeout) { this.ioTimeout = ioTimeout; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    public int getDatabase() { return database; }
    public void setDatabase(int database) { this.database = database; }
    public int getRespVersion() { return respVersion; }
    public void setRespVersion(int respVersion) { this.respVersion = respVersion; }
    public String getClientName() { return clientName; }
    public void setClientName(String clientName) { this.clientName = clientName; }
    public boolean isBusyPoll() { return busyPoll; }
    public void setBusyPoll(boolean busyPoll) { this.busyPoll = busyPoll; }
    public String getCacheKeyPrefix() { return cacheKeyPrefix; }
    public void setCacheKeyPrefix(String cacheKeyPrefix) { this.cacheKeyPrefix = cacheKeyPrefix; }
    public Duration getCacheTtl() { return cacheTtl; }
    public void setCacheTtl(Duration cacheTtl) { this.cacheTtl = cacheTtl; }
    public String getCacheDeserializationFilter() { return cacheDeserializationFilter; }
    public void setCacheDeserializationFilter(String cacheDeserializationFilter) { this.cacheDeserializationFilter = cacheDeserializationFilter; }
    public Tls getTls() { return tls; }
    public void setTls(Tls tls) { this.tls = tls; }
}
