package ai.intellistream.zettuce;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Thread-safe, shared asynchronous Valkey/Redis command facade backed by a {@link ValkeyRdmaPool} and a blocking
 * {@link Executor}.
 * <p>
 * Unlike {@link ValkeyRdmaConnection} (which is single-threaded and blocking), {@code ValkeyRdmaAsyncCommands} is safe to
 * share across all application threads and Netty/Vert.x event loops (for example, as a {@code @Singleton} bean in Micronaut,
 * Spring WebFlux, or reactive Quarkus). Every command borrows a connection from the pool, runs it on the configured blocking
 * {@link Executor}, and returns the connection immediately upon completion without blocking the caller's event-loop thread.
 *
 * <h2>Minimizing Overhead</h2>
 * <ul>
 *   <li><strong>Already on a worker/blocking thread? Use {@link ValkeyRdmaPool#execute} directly:</strong>
 *       Synchronous {@code pool.execute(...)} adds virtually zero overhead (~0.02–0.08 &mu;s) over a raw connection and
 *       avoids per-command {@link CompletableFuture} dispatch. In Micronaut controllers annotated with
 *       {@code @ExecuteOn(TaskExecutors.BLOCKING)} or Spring MVC worker threads, prefer synchronous
 *       {@code pool.execute(...)}.</li>
 *   <li><strong>Calling from a Netty/Vert.x event loop? Use {@link ValkeyRdmaPool#async()} (platform threads):</strong>
 *       Blocking native FFM calls ({@code epoll_wait}, {@code io_uring_enter}, RDMA CQ waits) pin JVM virtual-thread
 *       carriers; {@link ValkeyRdmaPool#async()} therefore uses a bounded pool of daemon platform threads (sized to
 *       {@code maxTotal}) by default, enforcing {@code borrowTimeout} from submission time. Supply a custom platform-thread
 *       {@link Executor} via {@link ValkeyRdmaPool#async(Executor)} if your framework manages its own blocking pool.</li>
 *   <li><strong>Batch multi-command operations:</strong> Prefer {@link #withConnection(Function)} or
 *       {@link #executeBatch(Consumer)} over chaining separate {@code async.get(...).thenCompose(v -> async.expire(...))}
 *       calls so you pay only one executor handoff and one pool borrow per logical operation.</li>
 * </ul>
 */
public final class ValkeyRdmaAsyncCommands {

    private final ValkeyRdmaPool pool;

    private final Executor executor;

    public ValkeyRdmaAsyncCommands(ValkeyRdmaPool pool, Executor blockingExecutor) {
        Preconditions.notNull(pool, "Pool must not be null");
        Preconditions.notNull(blockingExecutor, "Blocking executor must not be null");
        this.pool = pool;
        this.executor = blockingExecutor;
    }

    public ValkeyRdmaPool pool() {
        return pool;
    }

    public Executor executor() {
        return executor;
    }

    public ValkeyRdmaPool.PoolMetrics poolMetrics() {
        return pool.metrics();
    }

    public <R> CompletableFuture<R> withConnection(Function<ValkeyRdmaConnection, R> action) {
        return pool.executeAsync(action, executor);
    }

    public CompletableFuture<Void> withConnectionVoid(Consumer<ValkeyRdmaConnection> action) {
        return pool.executeVoidAsync(action, executor);
    }

    public CompletableFuture<List<Object>> executeBatch(Consumer<ValkeyRdmaBatch> builder) {
        Preconditions.notNull(builder, "Batch builder must not be null");
        return pool.executeAsync(conn -> {
            ValkeyRdmaBatch batch = conn.batch();
            try {
                builder.accept(batch);
                return batch.execute();
            } catch (Throwable t) {
                conn.batchResetQuietly();
                throw t;
            }
        }, executor);
    }

    public CompletableFuture<String> ping() {
        return pool.executeAsync(ValkeyRdmaConnection::ping, executor);
    }

    public CompletableFuture<String> echo(String message) {
        return pool.executeAsync(conn -> conn.echo(message), executor);
    }

    public CompletableFuture<String> get(String key) {
        return pool.executeAsync(conn -> conn.get(key), executor);
    }

    public CompletableFuture<byte[]> getBytes(byte[] key) {
        return pool.executeAsync(conn -> conn.getBytes(key), executor);
    }

    public CompletableFuture<String> set(String key, String value) {
        return pool.executeAsync(conn -> conn.set(key, value), executor);
    }

    public CompletableFuture<String> setEx(String key, long seconds, String value) {
        return pool.executeAsync(conn -> conn.setEx(key, seconds, value), executor);
    }

    public CompletableFuture<String> setPx(String key, long millis, String value) {
        return pool.executeAsync(conn -> conn.setPx(key, millis, value), executor);
    }

    public CompletableFuture<Boolean> setNx(String key, String value) {
        return pool.executeAsync(conn -> conn.setNx(key, value), executor);
    }

    public CompletableFuture<Boolean> setXx(String key, String value) {
        return pool.executeAsync(conn -> conn.setXx(key, value), executor);
    }

    public CompletableFuture<String> setBytes(byte[] key, byte[] value) {
        return pool.executeAsync(conn -> conn.setBytes(key, value), executor);
    }

    public CompletableFuture<Long> del(String key) {
        return pool.executeAsync(conn -> conn.del(key), executor);
    }

    public CompletableFuture<Long> del(String... keys) {
        return pool.executeAsync(conn -> conn.del(keys), executor);
    }

    public CompletableFuture<Long> exists(String... keys) {
        return pool.executeAsync(conn -> conn.exists(keys), executor);
    }

    public CompletableFuture<Long> incr(String key) {
        return pool.executeAsync(conn -> conn.incr(key), executor);
    }

    public CompletableFuture<Long> decr(String key) {
        return pool.executeAsync(conn -> conn.decr(key), executor);
    }

    public CompletableFuture<Long> incrBy(String key, long delta) {
        return pool.executeAsync(conn -> conn.incrBy(key, delta), executor);
    }

    public CompletableFuture<List<String>> mget(String... keys) {
        return pool.executeAsync(conn -> conn.mget(keys), executor);
    }

    public CompletableFuture<String> mset(Map<String, String> map) {
        return pool.executeAsync(conn -> conn.mset(map), executor);
    }

    public CompletableFuture<Boolean> expire(String key, long seconds) {
        return pool.executeAsync(conn -> conn.expire(key, seconds), executor);
    }

    public CompletableFuture<Long> ttl(String key) {
        return pool.executeAsync(conn -> conn.ttl(key), executor);
    }

    public CompletableFuture<Long> hset(String key, String field, String value) {
        return pool.executeAsync(conn -> conn.hset(key, field, value), executor);
    }

    public CompletableFuture<String> hget(String key, String field) {
        return pool.executeAsync(conn -> conn.hget(key, field), executor);
    }

    public CompletableFuture<Long> hdel(String key, String... fields) {
        return pool.executeAsync(conn -> conn.hdel(key, fields), executor);
    }

    public CompletableFuture<Map<String, String>> hgetAll(String key) {
        return pool.executeAsync(conn -> conn.hgetAll(key), executor);
    }

    public CompletableFuture<Long> lpush(String key, String... values) {
        return pool.executeAsync(conn -> conn.lpush(key, values), executor);
    }

    public CompletableFuture<Long> rpush(String key, String... values) {
        return pool.executeAsync(conn -> conn.rpush(key, values), executor);
    }

    public CompletableFuture<String> lpop(String key) {
        return pool.executeAsync(conn -> conn.lpop(key), executor);
    }

    public CompletableFuture<String> rpop(String key) {
        return pool.executeAsync(conn -> conn.rpop(key), executor);
    }

    public CompletableFuture<List<String>> lrange(String key, long start, long stop) {
        return pool.executeAsync(conn -> conn.lrange(key, start, stop), executor);
    }

    public CompletableFuture<Long> sadd(String key, String... members) {
        return pool.executeAsync(conn -> conn.sadd(key, members), executor);
    }

    public CompletableFuture<Long> srem(String key, String... members) {
        return pool.executeAsync(conn -> conn.srem(key, members), executor);
    }

    public CompletableFuture<Set<String>> smembers(String key) {
        return pool.executeAsync(conn -> conn.smembers(key), executor);
    }

    public CompletableFuture<Boolean> sismember(String key, String member) {
        return pool.executeAsync(conn -> conn.sismember(key, member), executor);
    }

    public CompletableFuture<Long> zadd(String key, double score, String member) {
        return pool.executeAsync(conn -> conn.zadd(key, score, member), executor);
    }

    public CompletableFuture<Double> zscore(String key, String member) {
        return pool.executeAsync(conn -> conn.zscore(key, member), executor);
    }

    public CompletableFuture<List<String>> zrange(String key, long start, long stop) {
        return pool.executeAsync(conn -> conn.zrange(key, start, stop), executor);
    }

    public CompletableFuture<String> xadd(String key, String id, Map<String, String> fields) {
        return pool.executeAsync(conn -> conn.xadd(key, id, fields), executor);
    }

    public CompletableFuture<Object> xread(String key, String lastId, int count) {
        return pool.executeAsync(conn -> conn.xread(key, lastId, count), executor);
    }

    public CompletableFuture<Object> eval(String script, List<String> keys, List<String> scriptArgs) {
        return pool.executeAsync(conn -> conn.eval(script, keys, scriptArgs), executor);
    }

    public CompletableFuture<Object> evalsha(String sha1, List<String> keys, List<String> scriptArgs) {
        return pool.executeAsync(conn -> conn.evalsha(sha1, keys, scriptArgs), executor);
    }

    public CompletableFuture<ValkeyRdmaConnection.ScanResult> scan(String cursor, String pattern, int count) {
        return pool.executeAsync(conn -> conn.scan(cursor, pattern, count), executor);
    }

    public CompletableFuture<Object> execute(String... args) {
        return pool.executeAsync(conn -> conn.execute(args), executor);
    }

    public CompletableFuture<Object> executeRaw(byte[]... args) {
        return pool.executeAsync(conn -> conn.executeRaw(args), executor);
    }

}
