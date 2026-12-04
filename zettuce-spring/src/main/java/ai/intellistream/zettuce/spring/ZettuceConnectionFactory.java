package ai.intellistream.zettuce.spring;

import ai.intellistream.zettuce.RdmaConnectionOptions;
import ai.intellistream.zettuce.ValkeyRdmaClient;
import ai.intellistream.zettuce.ValkeyRdmaConnection;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import java.util.Objects;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.data.redis.connection.RedisClusterConnection;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisSentinelConnection;

/**
 * Spring Data Redis {@link RedisConnectionFactory} backed by a {@link ValkeyRdmaPool}.
 * <p>
 * Supports {@code RedisTemplate}, {@code StringRedisTemplate}, and {@code RedisCacheManager}
 * ({@code @Cacheable}, {@code @CachePut}, {@code @CacheEvict}) across core Strings, Keys, Hashes, Lists, Sets,
 * Sorted Sets, Geo, HyperLogLog, Scripting, Server, Transactions, and Pipelines.
 *
 * @since 1.0
 */
public final class ZettuceConnectionFactory implements RedisConnectionFactory, InitializingBean, DisposableBean {

    private final String host;
    private final int port;
    private final RdmaConnectionOptions options;
    private final int poolMaxSize;
    private final boolean ownsPool;
    private volatile ValkeyRdmaPool pool;
    private volatile boolean convertPipelineAndTxResults = true;

    public ZettuceConnectionFactory(String host, int port) {
        this(host, port, RdmaConnectionOptions.defaults(), 16);
    }

    public ZettuceConnectionFactory(String host, int port, RdmaConnectionOptions options, int poolMaxSize) {
        this.host = Objects.requireNonNull(host, "host must not be null");
        this.port = port;
        this.options = options != null ? options : RdmaConnectionOptions.defaults();
        this.poolMaxSize = Math.max(1, poolMaxSize);
        this.ownsPool = true;
    }

    public ZettuceConnectionFactory(ValkeyRdmaPool externalPool) {
        this.pool = Objects.requireNonNull(externalPool, "externalPool must not be null");
        this.host = null;
        this.port = 0;
        this.options = null;
        this.poolMaxSize = externalPool.metrics().maxTotal();
        this.ownsPool = false;
    }

    @Override
    public void afterPropertiesSet() {
        ensurePool();
    }

    private ValkeyRdmaPool ensurePool() {
        ValkeyRdmaPool p = this.pool;
        if (p == null) {
            synchronized (this) {
                p = this.pool;
                if (p == null) {
                    p = ValkeyRdmaClient.create(host, port, options).createPool(poolMaxSize);
                    this.pool = p;
                }
            }
        }
        return p;
    }

    public ValkeyRdmaPool getPool() {
        return ensurePool();
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public RdmaConnectionOptions getOptions() {
        return options;
    }

    @Override
    public RedisConnection getConnection() {
        try {
            ValkeyRdmaConnection leased = ensurePool().borrow();
            return new ZettuceRedisConnection(leased);
        } catch (RuntimeException ex) {
            DataAccessException translated = translateExceptionIfPossible(ex);
            throw translated != null ? translated : ex;
        }
    }

    @Override
    public RedisClusterConnection getClusterConnection() {
        throw new InvalidDataAccessApiUsageException(
                "ZettuceConnectionFactory is configured in standalone mode; use ValkeyRdmaClusterClient for cluster operations");
    }

    @Override
    public boolean getConvertPipelineAndTxResults() {
        return convertPipelineAndTxResults;
    }

    public void setConvertPipelineAndTxResults(boolean convertPipelineAndTxResults) {
        this.convertPipelineAndTxResults = convertPipelineAndTxResults;
    }

    @Override
    public RedisSentinelConnection getSentinelConnection() {
        throw new InvalidDataAccessApiUsageException("Sentinel connection is not configured on ZettuceConnectionFactory");
    }

    @Override
    public DataAccessException translateExceptionIfPossible(RuntimeException ex) {
        return ZettuceExceptionConverter.INSTANCE.translateExceptionIfPossible(ex);
    }

    @Override
    public void destroy() {
        ValkeyRdmaPool p = this.pool;
        if (ownsPool && p != null) {
            p.close();
        }
    }

}
