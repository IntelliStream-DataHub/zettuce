package ai.intellistream.zettuce.spring;

import ai.intellistream.zettuce.CommandListener;
import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cache.CacheManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Spring Boot auto-configuration wiring {@link ZettuceConnectionFactory}, {@link RedisTemplate},
 * {@link StringRedisTemplate}, and {@link RedisCacheManager}.
 *
 * @since 1.0
 */
@AutoConfiguration(beforeName = {
        "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
        "org.springframework.boot.autoconfigure.cache.CacheAutoConfiguration"
})
@ConditionalOnClass({ ZettuceConnectionFactory.class, RedisTemplate.class })
@ConditionalOnProperty(prefix = "zettuce", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ZettuceProperties.class)
public class ZettuceAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(RedisConnectionFactory.class)
    public ZettuceConnectionFactory zettuceConnectionFactory(
            ZettuceProperties properties,
            ObjectProvider<CommandListener> commandListeners) {
        List<CommandListener> listeners = commandListeners.orderedStream().toList();
        CommandListener combined = composeListeners(listeners);
        return new ZettuceConnectionFactory(
                properties.getHost(),
                properties.getPort(),
                properties.toConnectionOptions(combined),
                properties.getPoolMaxSize());
    }

    @Bean
    @ConditionalOnSingleCandidate(RedisConnectionFactory.class)
    @ConditionalOnMissingBean(name = "redisTemplate")
    public RedisTemplate<Object, Object> redisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<Object, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);
        return template;
    }

    @Bean
    @ConditionalOnSingleCandidate(RedisConnectionFactory.class)
    @ConditionalOnMissingBean(StringRedisTemplate.class)
    public StringRedisTemplate stringRedisTemplate(RedisConnectionFactory connectionFactory) {
        return new StringRedisTemplate(connectionFactory);
    }

    @Bean
    @Conditional(RedisCacheTypeCondition.class)
    @ConditionalOnSingleCandidate(RedisConnectionFactory.class)
    @ConditionalOnMissingBean(CacheManager.class)
    public RedisCacheManager zettuceCacheManager(
            RedisConnectionFactory connectionFactory,
            ZettuceProperties properties,
            Environment environment) {
        RedisCacheConfiguration cfg = RedisCacheConfiguration.defaultCacheConfig();
        Duration ttl = properties.getCacheTtl();
        if (ttl == null) {
            ttl = environment.getProperty("spring.cache.redis.time-to-live", Duration.class);
        }
        if (ttl != null && !ttl.isZero() && !ttl.isNegative()) {
            cfg = cfg.entryTtl(ttl);
        }
        String keyPrefix = environment.getProperty("spring.cache.redis.key-prefix");
        if (keyPrefix != null && !keyPrefix.isEmpty()) {
            cfg = cfg.prefixCacheNameWith(keyPrefix);
        }
        return RedisCacheManager.builder(connectionFactory)
                .cacheDefaults(cfg)
                .build();
    }

    static final class RedisCacheTypeCondition implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            String type = context.getEnvironment().getProperty("spring.cache.type");
            return type == null || type.isBlank() || "redis".equalsIgnoreCase(type.trim());
        }
    }

    static CommandListener composeListeners(List<CommandListener> listeners) {
        if (listeners == null || listeners.isEmpty()) {
            return null;
        }
        if (listeners.size() == 1) {
            return listeners.get(0);
        }
        CommandListener[] arr = listeners.toArray(CommandListener[]::new);
        return new CommandListener() {
            @Override
            public Object onCommandStart(CommandContext ctx) {
                Object[] tokens = new Object[arr.length];
                for (int i = 0; i < arr.length; i++) {
                    try {
                        tokens[i] = arr[i].onCommandStart(ctx);
                    } catch (Throwable ignored) {
                    }
                }
                return tokens;
            }

            @Override
            public void onCommandSuccess(CommandContext ctx, Object token, long durationNanos) {
                Object[] tokens = token instanceof Object[] t ? t : null;
                for (int i = 0; i < arr.length; i++) {
                    try {
                        arr[i].onCommandSuccess(ctx, tokens != null ? tokens[i] : null, durationNanos);
                    } catch (Throwable ignored) {
                    }
                }
            }

            @Override
            public void onCommandError(CommandContext ctx, Object token, long durationNanos, Throwable error) {
                Object[] tokens = token instanceof Object[] t ? t : null;
                for (int i = 0; i < arr.length; i++) {
                    try {
                        arr[i].onCommandError(ctx, tokens != null ? tokens[i] : null, durationNanos, error);
                    } catch (Throwable ignored) {
                    }
                }
            }
        };
    }

}
