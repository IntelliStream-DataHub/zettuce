package ai.intellistream.zettuce;

/**
 * Runtime exception thrown when an RDMA transport or client operation fails.
 */
public class RdmaException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public RdmaException(String msg) {
        super(msg);
    }

    public RdmaException(String msg, Throwable cause) {
        super(msg, cause);
    }

    public RdmaException(Throwable cause) {
        super(cause);
    }

}
