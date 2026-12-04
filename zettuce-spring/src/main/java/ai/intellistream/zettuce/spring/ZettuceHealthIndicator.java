package ai.intellistream.zettuce.spring;

import java.util.Objects;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.data.redis.connection.RedisConnection;

/**
 * Spring Boot Actuator {@link HealthIndicator} probing Valkey liveness via {@link ZettuceConnectionFactory}.
 *
 * @since 1.0
 */
public final class ZettuceHealthIndicator implements HealthIndicator {

    private final ZettuceConnectionFactory connectionFactory;

    public ZettuceHealthIndicator(ZettuceConnectionFactory connectionFactory) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
    }

    @Override
    public Health health() {
        try (RedisConnection conn = connectionFactory.getConnection()) {
            String pong = conn.ping();
            Health.Builder b = Health.up().withDetail("ping", pong != null ? pong : "PONG");
            if (connectionFactory.getHost() != null) {
                b.withDetail("host", connectionFactory.getHost())
                        .withDetail("port", connectionFactory.getPort());
            }
            if (connectionFactory.getOptions() != null) {
                b.withDetail("transport", connectionFactory.getOptions().getTransport().name());
            }
            var m = connectionFactory.getPool().metrics();
            b.withDetail("poolActive", m.active())
                    .withDetail("poolIdle", m.idle())
                    .withDetail("poolMax", m.maxTotal());
            return b.build();
        } catch (Exception ex) {
            return Health.down(ex).build();
        }
    }

}
