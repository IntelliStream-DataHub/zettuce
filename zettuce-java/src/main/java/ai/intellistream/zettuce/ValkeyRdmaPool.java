package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;


/**
 * Bounded, lock-free connection pool for {@link ValkeyRdmaConnection} with HCA resource protection.
 * <p>
 * RDMA Queue Pairs are single-owner and pin registered Memory Regions on the NIC. Enforcing {@code maxTotal} via a
 * {@link Semaphore} with configurable {@code borrowTimeout} prevents traffic spikes from exhausting HCA QP/MR limits while
 * keeping steady-state borrow/release on a lock-free {@link ConcurrentLinkedDeque}.
 *
 * @since 8.0
 */
public final class ValkeyRdmaPool implements AutoCloseable {

    public record PoolMetrics(int active, int idle, int maxTotal, int maxIdle, long borrowedTotal, long evictedTotal,
            long timeoutsTotal) {
    }

    private record PooledEntry(ValkeyRdmaConnection conn, long lastUsedNanos) {
    }

    private final ValkeyRdmaClient client;

    private final int maxTotal;

    private final int maxIdle;

    private final long borrowTimeoutNanos;

    private final long idleTimeoutNanos;

    private final Semaphore permits;

    private final ConcurrentLinkedDeque<PooledEntry> idle = new ConcurrentLinkedDeque<>();

    private final AtomicInteger activeCount = new AtomicInteger();

    private final AtomicLong borrowedTotal = new AtomicLong();

    private final AtomicLong evictedTotal = new AtomicLong();

    private final AtomicLong timeoutsTotal = new AtomicLong();

    private volatile boolean closed;

    ValkeyRdmaPool(ValkeyRdmaClient client, int maxSize) {
        this(client, maxSize, maxSize, Duration.ofSeconds(5), Duration.ofSeconds(60));
    }

    public ValkeyRdmaPool(ValkeyRdmaClient client, int maxTotal, int maxIdle, Duration borrowTimeout, Duration idleTimeout) {
        Preconditions.notNull(client, "Client must not be null");
        Preconditions.isTrue(maxTotal > 0, "maxTotal must be positive");
        Preconditions.isTrue(maxIdle > 0 && maxIdle <= maxTotal, "maxIdle must be in [1, maxTotal]");
        this.client = client;
        this.maxTotal = maxTotal;
        this.maxIdle = maxIdle;
        this.borrowTimeoutNanos = borrowTimeout != null ? borrowTimeout.toNanos() : TimeUnit.SECONDS.toNanos(5);
        this.idleTimeoutNanos = idleTimeout != null ? idleTimeout.toNanos() : TimeUnit.SECONDS.toNanos(60);
        this.permits = new Semaphore(maxTotal, false);
    }

    public ValkeyRdmaConnection borrow() {
        if (closed) {
            throw new RdmaException("ValkeyRdmaPool is closed");
        }
        boolean acquired;
        try {
            acquired = permits.tryAcquire(borrowTimeoutNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RdmaException("Interrupted waiting for pooled connection", e);
        }
        if (!acquired) {
            timeoutsTotal.incrementAndGet();
            throw new RdmaException("ValkeyRdmaPool exhausted (maxTotal=" + maxTotal + "): borrow timeout");
        }

        if (closed) {
            permits.release();
            throw new RdmaException("ValkeyRdmaPool is closed");
        }

        long now = System.nanoTime();
        try {
            for (;;) {
                PooledEntry entry = idle.pollFirst();
                if (entry == null) {
                    ValkeyRdmaConnection fresh = client.connect();
                    activeCount.incrementAndGet();
                    borrowedTotal.incrementAndGet();
                    return fresh;
                }
                boolean expired = idleTimeoutNanos > 0 && (now - entry.lastUsedNanos()) > idleTimeoutNanos;
                if (!expired && entry.conn().isOpen() && !entry.conn().inTransaction()) {
                    activeCount.incrementAndGet();
                    borrowedTotal.incrementAndGet();
                    return entry.conn();
                }
                evictedTotal.incrementAndGet();
                entry.conn().close();
            }
        } catch (Throwable t) {
            permits.release();
            throw t;
        }
    }

    public void release(ValkeyRdmaConnection conn) {
        if (conn == null) {
            return;
        }
        activeCount.decrementAndGet();
        try {
            if (closed || !conn.isOpen() || conn.inTransaction() || idle.size() >= maxIdle) {
                conn.close();
            } else {
                idle.offerFirst(new PooledEntry(conn, System.nanoTime()));
            }
        } finally {
            permits.release();
        }
    }

    public <R> R execute(Function<ValkeyRdmaConnection, R> action) {
        ValkeyRdmaConnection conn = borrow();
        try {
            return action.apply(conn);
        } finally {
            release(conn);
        }
    }

    public PoolMetrics metrics() {
        return new PoolMetrics(activeCount.get(), idle.size(), maxTotal, maxIdle, borrowedTotal.get(), evictedTotal.get(),
                timeoutsTotal.get());
    }

    @Override
    public void close() {
        closed = true;
        PooledEntry entry;
        while ((entry = idle.pollFirst()) != null) {
            entry.conn().close();
        }
    }

}
