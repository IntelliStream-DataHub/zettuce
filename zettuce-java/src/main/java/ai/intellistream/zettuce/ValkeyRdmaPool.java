package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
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
 *       Whenever your handler is already running on a worker/blocking platform thread (Spring Boot MVC worker pool,
 *       Micronaut {@code @ExecuteOn(TaskExecutors.BLOCKING)}, Quarkus {@code @Blocking}), call {@link #execute(Function)}
 *       directly. Do <em>not</em> bounce to {@link #executeAsync(Function, Executor)} from an already-offloaded thread, as
 *       that pays a redundant thread handoff.</li>
 *   <li><strong>Event-loop-safe path — use {@link #async()} / {@link #async(Executor)}:</strong>
 *       Use {@link ValkeyRdmaAsyncCommands} or {@link #executeAsync(Function, Executor)} when called from a non-blocking
 *       event loop (Netty in Micronaut/WebFlux, Vert.x in Quarkus) that must return a {@link CompletableFuture} without
 *       blocking the event-loop thread.</li>
 *   <li><strong>Platform threads for native FFM I/O (PF-5):</strong> Blocking native FFM calls ({@code epoll_wait},
 *       {@code io_uring_enter}, RDMA CQ waits) pin JVM virtual-thread carrier threads, which can starve unrelated virtual
 *       threads under slow responses. {@link #async()} and {@link #executeAsync(Function)} therefore use a bounded pool of
 *       daemon platform threads (sized to {@code maxTotal}) by default; supply a custom {@link Executor} via
 *       {@link #async(Executor)} if you manage your own blocking thread pool.</li>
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

    private final ValkeyRdmaClient client;

    private final int maxTotal;

    private final int maxIdle;

    private final long borrowTimeoutNanos;

    private final long idleTimeoutNanos;

    private final Semaphore permits;

    private final ConcurrentLinkedDeque<ValkeyRdmaConnection> idle = new ConcurrentLinkedDeque<>();

    private final AtomicInteger idleCount = new AtomicInteger();

    private final AtomicInteger activeCount = new AtomicInteger();

    private final AtomicLong borrowedTotal = new AtomicLong();

    private final AtomicLong evictedTotal = new AtomicLong();

    private final AtomicLong timeoutsTotal = new AtomicLong();

    private static final AtomicInteger ASYNC_POOL_SEQ = new AtomicInteger();

    private volatile boolean closed;

    private volatile ExecutorService ownedAsyncExecutor;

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
        // Uncontended fast path: skip System.nanoTime() when a permit is immediately available.
        if (permits.tryAcquire()) {
            return acquireConnectionAfterPermit();
        }
        return borrowSlow(System.nanoTime() + borrowTimeoutNanos, false);
    }

    private ValkeyRdmaConnection borrowWithDeadline(long deadlineNanos, boolean queued) {
        if (closed) {
            throw new RdmaException("ValkeyRdmaPool is closed");
        }
        if (queued && borrowTimeoutNanos > 0L && (deadlineNanos - System.nanoTime()) <= 0L) {
            timeoutsTotal.incrementAndGet();
            throw new RdmaException("ValkeyRdmaPool exhausted (maxTotal=" + maxTotal + "): borrow timeout");
        }
        if (permits.tryAcquire()) {
            return acquireConnectionAfterPermit();
        }
        return borrowSlow(deadlineNanos, queued);
    }

    private ValkeyRdmaConnection borrowSlow(long deadlineNanos, boolean queued) {
        long remainingNanos = deadlineNanos - System.nanoTime();
        boolean acquired;
        if (queued && borrowTimeoutNanos > 0L && remainingNanos <= 0L) {
            // Deadline already elapsed while waiting in the async executor queue.
            acquired = false;
        } else if (remainingNanos <= 0L) {
            acquired = permits.tryAcquire();
        } else {
            try {
                acquired = permits.tryAcquire(remainingNanos, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RdmaException("Interrupted waiting for pooled connection", e);
            }
        }
        if (!acquired) {
            timeoutsTotal.incrementAndGet();
            throw new RdmaException("ValkeyRdmaPool exhausted (maxTotal=" + maxTotal + "): borrow timeout");
        }
        return acquireConnectionAfterPermit();
    }

    private ValkeyRdmaConnection acquireConnectionAfterPermit() {
        if (closed) {
            permits.release();
            throw new RdmaException("ValkeyRdmaPool is closed");
        }

        boolean hasNow = false;
        long now = 0L;
        try {
            for (;;) {
                ValkeyRdmaConnection entry = idle.pollFirst();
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
                idleCount.decrementAndGet();
                boolean expired = false;
                if (idleTimeoutNanos > 0L) {
                    if (!hasNow) {
                        now = System.nanoTime();
                        hasNow = true;
                    }
                    expired = (now - entry.poolLastUsedNanos) > idleTimeoutNanos;
                }
                // Connections in idle were already validated by release() via isPoolReusableUnshared().
                if (!expired) {
                    activeCount.incrementAndGet();
                    borrowedTotal.incrementAndGet();
                    return ValkeyRdmaConnection.leaseFrom(this, entry);
                }
                evictedTotal.incrementAndGet();
                entry.close();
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
        ValkeyRdmaConnection backing = conn.detachForPool(this);
        if (backing == ValkeyRdmaConnection.DETACH_ALREADY_RELEASED) {
            return;
        }
        activeCount.decrementAndGet();
        try {
            if (backing == ValkeyRdmaConnection.DETACH_EVICTED_IN_FLIGHT) {
                evictedTotal.incrementAndGet();
                return;
            }
            if (!closed && backing.hasActiveBatch()) {
                backing.batchResetQuietly();
            }
            // PL-1 (D3): Close any connection whose session state changed (SELECT/AUTH/HELLO/CLIENT SETNAME/WATCH/MULTI/SUBSCRIBE).
            boolean keep = false;
            if (!closed && backing.isPoolReusableUnshared()) {
                if (maxIdle == maxTotal) {
                    idleCount.incrementAndGet();
                    keep = true;
                } else {
                    for (;;) {
                        int cur = idleCount.get();
                        if (cur >= maxIdle) {
                            break;
                        }
                        if (idleCount.compareAndSet(cur, cur + 1)) {
                            keep = true;
                            break;
                        }
                    }
                }
            }
            if (!keep) {
                evictedTotal.incrementAndGet();
                backing.close();
            } else {
                backing.poolLastUsedNanos = (idleTimeoutNanos > 0L) ? System.nanoTime() : 0L;
                idle.offerFirst(backing);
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
        ValkeyRdmaConnection entry;
        while ((entry = idle.pollFirst()) != null) {
            idleCount.decrementAndGet();
            entry.close();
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

    private <R> R executeWithDeadline(Function<ValkeyRdmaConnection, R> action, long deadlineNanos) {
        ValkeyRdmaConnection conn = borrowWithDeadline(deadlineNanos, true);
        try {
            return action.apply(conn);
        } finally {
            release(conn);
        }
    }

    private void executeVoidWithDeadline(Consumer<ValkeyRdmaConnection> action, long deadlineNanos) {
        ValkeyRdmaConnection conn = borrowWithDeadline(deadlineNanos, true);
        try {
            action.accept(conn);
        } finally {
            release(conn);
        }
    }

    /**
     * Execute a pooled operation asynchronously on the supplied blocking {@link Executor} (such as Micronaut's
     * {@code TaskExecutors.BLOCKING} or an application-managed platform-thread pool) so non-blocking event-loop threads
     * (e.g. Netty) are never blocked. Enforces {@code borrowTimeout} from submission time so queue wait counts toward
     * backpressure.
     */
    public <R> CompletableFuture<R> executeAsync(Function<ValkeyRdmaConnection, R> action, Executor executor) {
        Preconditions.notNull(action, "Action must not be null");
        Preconditions.notNull(executor, "Executor must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        long deadlineNanos = System.nanoTime() + borrowTimeoutNanos;
        try {
            return CompletableFuture.supplyAsync(() -> executeWithDeadline(action, deadlineNanos), executor);
        } catch (RejectedExecutionException e) {
            if (closed) {
                return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed", e));
            }
            if (executor == ownedAsyncExecutor) {
                timeoutsTotal.incrementAndGet();
                return CompletableFuture.failedFuture(
                        new RdmaException("ValkeyRdmaPool async executor queue saturated (maxTotal=" + maxTotal + ")", e));
            }
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool async executor rejected task", e));
        }
    }

    /**
     * Execute a pooled void operation asynchronously on the supplied blocking {@link Executor}. Enforces
     * {@code borrowTimeout} from submission time.
     */
    public CompletableFuture<Void> executeVoidAsync(Consumer<ValkeyRdmaConnection> action, Executor executor) {
        Preconditions.notNull(action, "Action must not be null");
        Preconditions.notNull(executor, "Executor must not be null");
        if (closed) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        long deadlineNanos = System.nanoTime() + borrowTimeoutNanos;
        try {
            return CompletableFuture.runAsync(() -> executeVoidWithDeadline(action, deadlineNanos), executor);
        } catch (RejectedExecutionException e) {
            if (closed) {
                return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed", e));
            }
            if (executor == ownedAsyncExecutor) {
                timeoutsTotal.incrementAndGet();
                return CompletableFuture.failedFuture(
                        new RdmaException("ValkeyRdmaPool async executor queue saturated (maxTotal=" + maxTotal + ")", e));
            }
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool async executor rejected task", e));
        }
    }

    /**
     * Execute a pooled operation asynchronously using this pool's built-in bounded daemon platform-thread executor.
     */
    public <R> CompletableFuture<R> executeAsync(Function<ValkeyRdmaConnection, R> action) {
        Executor exec = defaultAsyncExecutorOrNull();
        if (exec == null) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        return executeAsync(action, exec);
    }

    /**
     * Execute a pooled void operation asynchronously using this pool's built-in bounded daemon platform-thread executor.
     */
    public CompletableFuture<Void> executeVoidAsync(Consumer<ValkeyRdmaConnection> action) {
        Executor exec = defaultAsyncExecutorOrNull();
        if (exec == null) {
            return CompletableFuture.failedFuture(new RdmaException("ValkeyRdmaPool is closed"));
        }
        return executeVoidAsync(action, exec);
    }

    /**
     * Create a shared, thread-safe {@link ValkeyRdmaAsyncCommands} facade backed by this pool and the given blocking
     * {@link Executor}. Safe to inject as a singleton across Netty / reactive event-loop threads.
     */
    public ValkeyRdmaAsyncCommands async(Executor blockingExecutor) {
        return new ValkeyRdmaAsyncCommands(this, blockingExecutor);
    }

    /**
     * Create a shared, thread-safe {@link ValkeyRdmaAsyncCommands} facade backed by this pool and its built-in bounded
     * daemon platform-thread executor (sized to {@code maxTotal} so native FFM I/O never pins virtual-thread carriers).
     */
    public ValkeyRdmaAsyncCommands async() {
        return new ValkeyRdmaAsyncCommands(this, defaultAsyncExecutor());
    }

    private Executor defaultAsyncExecutor() {
        Executor exec = defaultAsyncExecutorOrNull();
        if (exec == null) {
            throw new RdmaException("ValkeyRdmaPool is closed");
        }
        return exec;
    }

    private Executor defaultAsyncExecutorOrNull() {
        ExecutorService exec = ownedAsyncExecutor;
        if (exec == null) {
            synchronized (this) {
                if (closed) {
                    return null;
                }
                exec = ownedAsyncExecutor;
                if (exec == null) {
                    int poolId = ASYNC_POOL_SEQ.incrementAndGet();
                    AtomicInteger threadSeq = new AtomicInteger();
                    int queueCap = Math.max(maxTotal * 64, 1024);
                    ThreadPoolExecutor tpe = new ThreadPoolExecutor(
                            maxTotal,
                            maxTotal,
                            60L,
                            TimeUnit.SECONDS,
                            new LinkedBlockingQueue<>(queueCap),
                            r -> {
                                Thread t = new Thread(r, "zettuce-pool-async-" + poolId + "-" + threadSeq.incrementAndGet());
                                t.setDaemon(true);
                                return t;
                            },
                            new ThreadPoolExecutor.AbortPolicy());
                    tpe.allowCoreThreadTimeOut(true);
                    ownedAsyncExecutor = tpe;
                    exec = tpe;
                }
            }
        }
        return closed ? null : exec;
    }

    public PoolMetrics metrics() {
        return new PoolMetrics(activeCount.get(), Math.max(0, idleCount.get()), maxTotal, maxIdle, borrowedTotal.get(),
                evictedTotal.get(), timeoutsTotal.get());
    }

    /** Create a non-owning typed view over this pool using {@code codec}. */
    public <K, V> ZettuceTypedPool<K, V> withCodec(ZettuceCodec<K, V> codec) {
        return new ZettuceTypedPool<>(this, codec, false);
    }

    @Override
    public void close() {
        ExecutorService exec;
        synchronized (this) {
            closed = true;
            exec = ownedAsyncExecutor;
        }
        drainIdle();
        if (exec != null) {
            exec.shutdown();
        }
    }

}
