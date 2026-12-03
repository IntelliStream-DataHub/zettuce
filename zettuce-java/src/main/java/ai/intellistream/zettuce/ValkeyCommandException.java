package ai.intellistream.zettuce;

/**
 * Runtime exception thrown when the Valkey server returns a RESP error reply (e.g. {@code -ERR}, {@code -WRONGTYPE}).
 */
public class ValkeyCommandException extends RdmaException {

    private static final long serialVersionUID = 1L;

    public ValkeyCommandException(String msg) {
        super(msg);
    }

}
