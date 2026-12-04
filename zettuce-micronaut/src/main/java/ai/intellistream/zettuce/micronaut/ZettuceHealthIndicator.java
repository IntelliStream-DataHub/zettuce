package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.ValkeyRdmaPool;
import io.micronaut.context.annotation.Requires;
import io.micronaut.health.HealthStatus;
import io.micronaut.management.health.indicator.AbstractHealthIndicator;
import io.micronaut.management.health.indicator.HealthIndicator;
import jakarta.inject.Singleton;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Micronaut Management {@link HealthIndicator} probing Valkey liveness via {@link ValkeyRdmaPool}.
 *
 * @since 1.0
 */
@Singleton
@Requires(classes = HealthIndicator.class)
@Requires(beans = ValkeyRdmaPool.class)
public final class ZettuceHealthIndicator extends AbstractHealthIndicator<Map<String, Object>> {

    private final ValkeyRdmaPool pool;
    private final ZettuceConfiguration configuration;

    public ZettuceHealthIndicator(ValkeyRdmaPool pool, ZettuceConfiguration configuration) {
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.configuration = Objects.requireNonNull(configuration, "configuration must not be null");
    }

    @Override
    protected String getName() {
        return "zettuce";
    }

    @Override
    protected Map<String, Object> getHealthInformation() {
        String pong = pool.execute(c -> c.ping());
        this.healthStatus = HealthStatus.UP;
        var metrics = pool.metrics();
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("ping", pong != null ? pong : "PONG");
        details.put("host", configuration.getHost());
        details.put("port", configuration.getPort());
        details.put("transport", configuration.getTransport().name());
        details.put("poolActive", metrics.active());
        details.put("poolIdle", metrics.idle());
        details.put("poolMax", metrics.maxTotal());
        return details;
    }

}
