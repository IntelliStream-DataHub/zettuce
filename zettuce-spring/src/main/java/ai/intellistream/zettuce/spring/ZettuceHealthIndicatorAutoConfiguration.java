package ai.intellistream.zettuce.spring;

import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot auto-configuration registering {@link ZettuceHealthIndicator} only after
 * {@link ZettuceAutoConfiguration}, when a {@link ZettuceConnectionFactory} bean is present, and unless disabled via
 * {@code management.health.zettuce.enabled=false}.
 *
 * @since 1.0
 */
@AutoConfiguration(after = ZettuceAutoConfiguration.class)
@ConditionalOnClass(HealthIndicator.class)
@ConditionalOnProperty(prefix = "management.health.zettuce", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(ZettuceConnectionFactory.class)
public class ZettuceHealthIndicatorAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(name = "zettuceHealthIndicator")
    public ZettuceHealthIndicator zettuceHealthIndicator(ZettuceConnectionFactory connectionFactory) {
        return new ZettuceHealthIndicator(connectionFactory);
    }

}
