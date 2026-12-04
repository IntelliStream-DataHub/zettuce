package ai.intellistream.zettuce;

/**
 * Read routing preference for Valkey Cluster, Sentinel, and Master-Replica topologies.
 * <p>
 * Write commands always route to the master; read-only commands follow the configured {@code ReadFrom} policy.
 *
 * @since 1.0
 */
public enum ReadFrom {

    /** Always route reads to the master (default). */
    MASTER(0),
    /** Prefer the master; fall back to a replica if the master is unreachable. */
    MASTER_PREFERRED(1),
    /** Prefer replicas (round-robin); fall back to the master if no replica is available. */
    REPLICA_PREFERRED(2),
    /** Strictly route reads to replicas only (fail if no replica is reachable). */
    REPLICA(3),
    /** Round-robin reads across the master and all online replicas. */
    ANY(4),
    /** Route reads to the node (master or replica) with the lowest observed EWMA RTT. */
    LOWEST_LATENCY(5);

    private final int code;

    ReadFrom(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static ReadFrom fromCode(int code) {
        return switch (code) {
            case 1 -> MASTER_PREFERRED;
            case 2 -> REPLICA_PREFERRED;
            case 3 -> REPLICA;
            case 4 -> ANY;
            case 5 -> LOWEST_LATENCY;
            default -> MASTER;
        };
    }

}
