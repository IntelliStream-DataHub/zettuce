package ai.intellistream.zettuce.spring;

import ai.intellistream.zettuce.RdmaException;
import ai.intellistream.zettuce.ValkeyCommandException;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.support.PersistenceExceptionTranslator;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;

/**
 * Translates Zettuce exceptions ({@link RdmaException}, {@link ValkeyCommandException}) into Spring's
 * {@link DataAccessException} hierarchy.
 *
 * @since 1.0
 */
public final class ZettuceExceptionConverter implements PersistenceExceptionTranslator {

    public static final ZettuceExceptionConverter INSTANCE = new ZettuceExceptionConverter();

    @Override
    public DataAccessException translateExceptionIfPossible(RuntimeException ex) {
        if (ex instanceof DataAccessException dae) {
            return dae;
        }
        if (ex instanceof ValkeyCommandException vce) {
            return new RedisSystemException(vce.getMessage(), vce);
        }
        if (ex instanceof RdmaException re) {
            return new RedisConnectionFailureException(re.getMessage(), re);
        }
        return null;
    }

}
