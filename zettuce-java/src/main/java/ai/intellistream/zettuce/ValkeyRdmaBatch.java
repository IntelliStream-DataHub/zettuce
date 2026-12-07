package ai.intellistream.zettuce;

import java.util.List;

/**
 * C-engine-backed zero-copy pipelined batch builder for {@link ValkeyRdmaConnection}.
 * <p>
 * Commands added to a batch are encoded directly into the RDMA TX Memory Region in C and flushed together in a single
 * {@code IBV_WR_RDMA_WRITE_WITH_IMM} doorbell when {@link #execute()} or {@link #executeAndDiscard()} is called.
 *
 * @since 8.0
 */
public final class ValkeyRdmaBatch {

    private final ValkeyRdmaConnection connection;

    private final long generation;

    private int count;

    ValkeyRdmaBatch(ValkeyRdmaConnection connection, long generation) {
        this.connection = connection;
        this.generation = generation;
    }

    public ValkeyRdmaBatch ping() {
        connection.assertBatchGeneration(generation);
        connection.batchAddPing();
        count++;
        return this;
    }

    public ValkeyRdmaBatch get(String key) {
        connection.assertBatchGeneration(generation);
        connection.batchAddGet(key);
        count++;
        return this;
    }

    public ValkeyRdmaBatch getBytes(byte[] key) {
        Preconditions.notNull(key, "Key must not be null");
        connection.assertBatchGeneration(generation);
        connection.batchAddGetBytes(key);
        count++;
        return this;
    }

    public ValkeyRdmaBatch set(String key, String value) {
        connection.assertBatchGeneration(generation);
        connection.batchAddSet(key, value);
        count++;
        return this;
    }

    public ValkeyRdmaBatch setBytes(byte[] key, byte[] value) {
        Preconditions.notNull(key, "Key must not be null");
        Preconditions.notNull(value, "Value must not be null");
        connection.assertBatchGeneration(generation);
        connection.batchAddSetBytes(key, value);
        count++;
        return this;
    }

    public ValkeyRdmaBatch command(String... args) {
        connection.assertBatchGeneration(generation);
        connection.batchAddStringCommand(args);
        count++;
        return this;
    }

    public int size() {
        return count;
    }

    public List<Object> execute() {
        connection.assertBatchGeneration(generation);
        int n = count;
        count = 0;
        return connection.batchExec(n, generation, false);
    }

    /** Flush all queued commands in one RDMA doorbell and return bulk/string replies as raw {@code byte[]}. */
    public List<Object> executeBytes() {
        connection.assertBatchGeneration(generation);
        int n = count;
        count = 0;
        return connection.batchExec(n, generation, true);
    }

    public int executeAndDiscard() {
        connection.assertBatchGeneration(generation);
        int n = count;
        count = 0;
        return connection.batchExecAndDiscard(n, generation);
    }

}
