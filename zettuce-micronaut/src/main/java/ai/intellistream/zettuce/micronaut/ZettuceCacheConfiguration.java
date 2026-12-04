package ai.intellistream.zettuce.micronaut;

import io.micronaut.cache.CacheConfiguration;
import io.micronaut.context.annotation.EachProperty;
import io.micronaut.context.annotation.Parameter;
import io.micronaut.runtime.ApplicationConfiguration;

/**
 * Micronaut {@code @EachProperty("micronaut.caches")} configuration binding per-cache settings such as
 * {@code micronaut.caches.<name>.expire-after-write} for {@link ZettuceCacheManager}.
 *
 * @since 1.0
 */
@EachProperty(CacheConfiguration.PREFIX)
public class ZettuceCacheConfiguration extends CacheConfiguration {

    public ZettuceCacheConfiguration(
            @Parameter String cacheName,
            ApplicationConfiguration applicationConfiguration) {
        super(cacheName, applicationConfiguration);
    }

}
