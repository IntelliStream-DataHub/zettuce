package ai.intellistream.zettuce;

import java.util.ArrayList;
import java.util.List;

/**
 * Shard-aware pipelined batch builder for {@link ValkeyRdmaClusterClient}.
 * <p>
 * Queued commands are grouped by target cluster shard, flushed in one pipelined batch per shard, transparently retried
 * on individual {@code MOVED}/{@code ASK}/{@code TRYAGAIN}/{@code CLUSTERDOWN}/{@code LOADING} replies, and returned in
 * exact submission order. Per-command server errors (such as {@code WRONGTYPE}) are returned as
 * {@link ValkeyCommandException} elements at their corresponding index without aborting sibling replies.
 * <p>
 * Not thread-safe (create one batch per calling thread via {@link ValkeyRdmaClusterClient#batch()}).
 *
 * @since 1.0
 */
public final class ValkeyRdmaClusterBatch {

    record QueuedCommand(String routingKey, String[] args) {
    }

    private final ValkeyRdmaClusterClient cluster;

    private final List<QueuedCommand> queued = new ArrayList<>();

    ValkeyRdmaClusterBatch(ValkeyRdmaClusterClient cluster) {
        this.cluster = cluster;
    }

    public ValkeyRdmaClusterBatch get(String key) {
        Preconditions.notNull(key, "Key must not be null");
        queued.add(new QueuedCommand(key, new String[] { "GET", key }));
        return this;
    }

    public ValkeyRdmaClusterBatch set(String key, String value) {
        Preconditions.notNull(key, "Key must not be null");
        Preconditions.notNull(value, "Value must not be null");
        queued.add(new QueuedCommand(key, new String[] { "SET", key, value }));
        return this;
    }

    public ValkeyRdmaClusterBatch del(String key) {
        Preconditions.notNull(key, "Key must not be null");
        queued.add(new QueuedCommand(key, new String[] { "DEL", key }));
        return this;
    }

    public ValkeyRdmaClusterBatch incrBy(String key, long delta) {
        Preconditions.notNull(key, "Key must not be null");
        queued.add(new QueuedCommand(key, new String[] { "INCRBY", key, Long.toString(delta) }));
        return this;
    }

    public ValkeyRdmaClusterBatch command(String routingKey, String... args) {
        Preconditions.notEmpty(args, "Args must not be empty");
        for (String a : args) {
            Preconditions.notNull(a, "Command argument must not be null");
        }
        String upper = args[0].toUpperCase(java.util.Locale.ROOT);
        if ("MULTI".equals(upper) || "EXEC".equals(upper) || "DISCARD".equals(upper)
                || "WATCH".equals(upper) || "UNWATCH".equals(upper)) {
            throw new IllegalArgumentException(
                    "Transaction commands (MULTI/EXEC/DISCARD/WATCH/UNWATCH) are not supported in cluster batches");
        }
        queued.add(new QueuedCommand(routingKey, args.clone()));
        return this;
    }

    public int size() {
        return queued.size();
    }

    public ValkeyRdmaClusterBatch reset() {
        queued.clear();
        return this;
    }

    /**
     * Execute all queued commands grouped by target shard and return replies in exact submission order. Clears the
     * batch buffer after execution so the instance may be reused.
     */
    public List<Object> execute() {
        if (queued.isEmpty()) {
            return List.of();
        }
        List<QueuedCommand> snapshot = new ArrayList<>(queued);
        queued.clear();
        return cluster.executeBatch(snapshot);
    }

}
