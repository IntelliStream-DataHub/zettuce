package ai.intellistream.zettuce;

/**
 * Authentication credentials (optional ACL username + password/token) for Valkey {@code AUTH}.
 *
 * @param username optional ACL username ({@code null} or empty for legacy single-argument {@code AUTH <password>})
 * @param password password or short-lived token (for example, AWS IAM / GCP / Vault token)
 * @since 1.0
 */
public record Credentials(String username, String password) {

    public static Credentials of(String password) {
        return new Credentials(null, password);
    }

    public static Credentials of(String username, String password) {
        return new Credentials(username, password);
    }

    @Override
    public String toString() {
        return "Credentials[username=" + username + ", password=" + (password != null ? "[REDACTED]" : "null") + "]";
    }

}
