package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;


/**
 * Bounded, lock-free connection pool for {@link ValkeyRdmaConnection} with HCA resource protection.
 * <p>
 * RDMA Queue Pairs are single-owner and pin registered Memory Regions on the NIC. Enforcing {@code maxTotal} via a
 * {@link Semaphore} with configurable {@code borrowTimeout} prevents traffic spikes from exhausting HCA QP/MR limits while
 * keeping steady-state borrow/release on a lock-free {@link ConcurrentLinkedDeque}.
 *
 * <h2>Sync vs. Async Overhead Guidance (Spring Boot / Micronaut / Quarkus)</h2>
 * <ul>
 *   <li><strong>Fastest path — use synchronous {@link #execute(Function)} (~0.02–0.08 &mu;s pool overhead):</strong>
 *       Whenever your handler is already running on a worker or virtual thread (Spring Boot MVC, Micronaut
 *       {@code @ExecuteOn(TaskExecutors.BLOCKING)}, Quarkus {@code @RunOnVirtualThread} / {@code @Blocking}), call
 *       {@link #execute(Function)} directly. Do <em>not</em> bounce to {@link #executeAsync(Function, Executor)} from an
 *       already-offloaded thread, as that pays a redundant thread handoff.</li>
 *   <li><strong>Event-loop-safe path — use {@link #async()} / {@link #async(Executor)} (~4–5 &mu;s virtual-thread dispatch):</strong>
 *       Only use {@link ValkeyRdmaAsyncCommands} or {@link #executeAsync(Function, Executor)} when called from a
 *       non-blocking event loop (Netty in Micronaut/WebFlux, Vert.x in Quarkus) that must return a {@link CompletableFuture}
 *       without blocking the event-loop thread.</li>
 *   <li><strong>Prefer virtual threads for async dispatch:</strong> On Linux native transports, JDK 22+ virtual threads
 *       ({@link #async()} or Micronaut {@code executors.blocking.type: virtual}) add ~4–5 &mu;s p50 vs. ~10–80 &mu;s for
 *       idle fixed OS thread pools (futex/C-state wake latency).</li>
 *   <li><strong>Amortize multi-command flows:</strong> Group related commands (e.g., {@code GET} + {@code EXPIRE},
 *       {@code MULTI}/{@code EXEC}, or pipelined batches) inside a single {@link #execute(Function)},
 *       {@link ValkeyRdmaAsyncCommands#withConnection(Function)}, or
 *       {@link ValkeyRdmaAsyncCommands#executeBatch(Consumer)} call so borrow and thread-dispatch happen once per logical
 *       operation.</li>
 * </ul>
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

    private volatile ExecutorService ownedVirtualExecutor;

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
                    if (closed) {
                        fresh.close();
                        throw new RdmaException("ValkeyRdmaPool is closed");
                    }
                    activeCount.incrementAndGet();
                    borrowedTotal.incrementAndGet();
                    return ValkeyRdmaConnection.leaseFrom(this, fresh);
                }
                boolean expired = idleTimeoutNanos > 0 && (now - entry.lastUsedNanos()) > idleTimeoutNanos;
                if (!expired && entry.conn().isOpen() && !entry.conn().sessionChanged()) {
                    activeCount.incrementAndGet();
                    borrowedTotal.incrementAndGet();
                    return ValkeyRdmaConnection.leaseFrom(this, entry.conn());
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
        // PL-2: Detach lease once; double-release or try-with-resources + release is a safe no-op.
        ValkeyRdmaConnection.DetachResult detached = conn.detachForPool(this);
        if (detached.alreadyReleased()) {
            return;
        }
        activeCount.decrementAndGet();
        try {
            if (detached.evictedInFlight()) {
                evictedTotal.incrementAndGet();
                return;
            }
            ValkeyRdmaConnection backing = detached.backing();
            if (!closed) {
                backing.batchResetQuietly();
            }
            // PL-1 (D3): Close any connection whose session state changed (SELECT/AUTH/HELLO/CLIENT SETNAME/WATCH/MULTI/SUBSCRIBE).
            if (closed || !backing.isOpen() || backing.sessionChanged() || idle.size() >= maxIdle) {
                evictedTotal.incrementAndGet();
                backing.close();
            } else {
                idle.offerFirst(new PooledEntry(backing, System.nanoTime()));
                // PL-2: Re-check closed after offerFirst so concurrent close() cannot miss this entry.
                if (closed) {
                    drainIdle();
                }
            }
        } finally {
            permits.release();
        }
    }

    private void drainIdle() {
        PooledEntry entry;
        while ((entry = idle.pollFirst()) != null) {
            entry.conn().close();
        }
    }

    public <R> R execute(Function<ValkeyRdmaConnection, R> action) {
        Preconditions.notNull(action, "Action must not be null");
        ValkeyRdmaConnection conn = borrow();
        try {
            return action.apply(conn);
        } finally {
            release(conn);
        }
    }

    public void executeVoid(Consumer<ValkeyRdmaConnection> action) {
        Preconditions.notNull(action, "Action must not be null");
        ValkeyRdmaConnection conn = borrow();
        try {
            action.accept(conn);
        } finally {
            release(conn);
        }
    }

    /**
     * Execute a pooled operation asynchronously on the supplied blocking {@link Executor} (such as Micronaut's
     * {@code TaskExecutors.BLOCKING} or a Spring/Quarkus virtual-thread executor) so non-blocking event-loop threads (e.g.
     * Netty) are never blocked.
     */
    public <R> CompletableFuture<R> executeAsync(Function<ValkeyRdmaConnection, R> action, Executor executor) {
        Preconditions.notNull(action, "Action must not be null");
        Preconditions.notNull(executor, "Executor must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        return CompletableFuture.supplyAsync(() -> execute(action), executor);
    }

    /**
     * Execute a pooled void operation asynchronously on the supplied blocking {@link Executor}.
     */
    public CompletableFuture<Void> executeVoidAsync(Consumer<ValkeyRdmaConnection> action, Executor executor) {
        Preconditions.notNull(action, "Action must not be null");
        Preconditions.notNull(executor, "Executor must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        return CompletableFuture.runAsync(() -> executeVoid(action), executor);
    }

    /**
     * Execute a pooled operation asynchronously using this pool's built-in JDK 22+ virtual-thread executor.
     */
    public <R> CompletableFuture<R> executeAsync(Function<ValkeyRdmaConnection, R> action) {
        return executeAsync(action, defaultAsyncExecutor());
    }

    /**
     * Execute a pooled void operation asynchronously using this pool's built-in JDK 22+ virtual-thread executor.
     */
    public CompletableFuture<Void> executeVoidAsync(Consumer<ValkeyRdmaConnection> action) {
        return executeVoidAsync(action, defaultAsyncExecutor());
    }

    /**
     * Create a shared, thread-safe {@link ValkeyRdmaAsyncCommands} facade backed by this pool and the given blocking
     * {@link Executor}. Safe to inject as a singleton across Netty / reactive event-loop threads.
     */
    public ValkeyRdmaAsyncCommands async(Executor blockingExecutor) {
        return new ValkeyRdmaAsyncCommands(this, blockingExecutor);
    }

    /**
     * Create a shared, thread-safe {@link ValkeyRdmaAsyncCommands} facade backed by this pool and its built-in virtual-thread
     * executor.
     */
    public ValkeyRdmaAsyncCommands async() {
        return new ValkeyRdmaAsyncCommands(this, defaultAsyncExecutor());
    }

    private Executor defaultAsyncExecutor() {
        ExecutorService exec = ownedVirtualExecutor;
        if (exec == null) {
            synchronized (this) {
                exec = ownedVirtualExecutor;
                if (exec == null) {
                    exec = Executors.newVirtualThreadPerTaskExecutor();
                    ownedVirtualExecutor = exec;
                }
            }
        }
        return exec;
    }

    public PoolMetrics metrics() {
        return new PoolMetrics(activeCount.get(), idle.size(), maxTotal, maxIdle, borrowedTotal.get(), evictedTotal.get(),
                timeoutsTotal.get());
    }

    @Override
    public void close() {
        closed = true;
        drainIdle();
        ExecutorService exec = ownedVirtualExecutor;
        if (exec != null) {
            exec.shutdown();
        }
    }

}
