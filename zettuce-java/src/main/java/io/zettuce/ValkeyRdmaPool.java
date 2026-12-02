package io.zettuce;

import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.function.Function;


/**
 * Lock-free connection pool for {@link ValkeyRdmaConnection} backed by a {@link ConcurrentLinkedDeque}.
 * <p>
 * RDMA Queue Pairs are lock-free and single-owner; pooling gives multi-threaded Java applications dedicated RDMA QPs with zero
 * cross-thread lock contention on the data path.
 *
 * @since 8.0
 */
public final class ValkeyRdmaPool implements AutoCloseable {

    private final ValkeyRdmaClient client;

    private final int maxIdle;

    private final ConcurrentLinkedDeque<ValkeyRdmaConnection> idle = new ConcurrentLinkedDeque<>();

    private volatile boolean closed;

    ValkeyRdmaPool(ValkeyRdmaClient client, int maxIdle) {
        Preconditions.notNull(client, "Client must not be null");
        Preconditions.isTrue(maxIdle > 0, "maxIdle must be positive");
        this.client = client;
        this.maxIdle = maxIdle;
    }

    public ValkeyRdmaConnection borrow() {
        if (closed) {
            throw new RdmaException("ValkeyRdmaPool is closed");
        }
        for (;;) {
            ValkeyRdmaConnection conn = idle.pollFirst();
            if (conn == null) {
                return client.connect();
            }
            if (conn.isOpen()) {
                return conn;
            }
            conn.close();
        }
    }

    public void release(ValkeyRdmaConnection conn) {
        if (conn == null) {
            return;
        }
        if (closed || !conn.isOpen() || idle.size() >= maxIdle) {
            conn.close();
            return;
        }
        idle.offerFirst(conn);
    }

    public <R> R execute(Function<ValkeyRdmaConnection, R> action) {
        ValkeyRdmaConnection conn = borrow();
        try {
            return action.apply(conn);
        } finally {
            release(conn);
        }
    }

    @Override
    public void close() {
        closed = true;
        ValkeyRdmaConnection conn;
        while ((conn = idle.pollFirst()) != null) {
            conn.close();
        }
    }

}
