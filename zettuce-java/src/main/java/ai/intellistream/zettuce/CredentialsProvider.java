package ai.intellistream.zettuce;

/**
 * Dynamic credential supplier invoked on every initial connect and reconnect (standalone, pool, cluster, and sentinel)
 * to support rotating passwords and short-lived IAM / Vault / OIDC tokens.
 * <p>
 * Implementations MUST be thread-safe when shared across a {@link ValkeyRdmaPool} or {@link ValkeyRdmaClusterClient}.
 *
 * @since 1.0
 */
@FunctionalInterface
public interface CredentialsProvider {

    /**
     * Resolve the current credentials to authenticate with.
     *
     * @return non-null {@link Credentials} containing the active password/token and optional username
     */
    Credentials resolve();

}
