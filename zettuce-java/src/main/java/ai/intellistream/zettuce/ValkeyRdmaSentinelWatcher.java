package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Live background Valkey Sentinel topology watcher backed by C {@code valkey_rdma_sentinel_watcher_t}.
 * <p>
 * Subscribes to Sentinel Pub/Sub ({@code +switch-master}, {@code +sdown}, {@code -sdown}, {@code +slave},
 * {@code +reboot}) with periodic polling fallback across a multi-Sentinel quorum list. Thread-safe.
 *
 * @since 1.0
 */
public final class ValkeyRdmaSentinelWatcher implements AutoCloseable {

    private final Object lifecycleLock = new Object();

    private MemorySegment handle;

    private Arena upcallArena;

    private int inFlight;

    private boolean closing;

    private boolean destroyed;

    private ValkeyRdmaSentinelWatcher(MemorySegment handle, Arena upcallArena) {
        this.handle = handle;
        this.upcallArena = upcallArena;
    }

    public static ValkeyRdmaSentinelWatcher start(List<ValkeyRdmaSentinel.HostPort> sentinels, String masterName,
            RdmaConnectionOptions options) {
        return start(sentinels, masterName, Duration.ofSeconds(5), options, null, null, null, null);
    }

    public static ValkeyRdmaSentinelWatcher start(List<ValkeyRdmaSentinel.HostPort> sentinels, String masterName,
            Duration pollInterval, RdmaConnectionOptions options, String sentinelUsername, String sentinelPassword,
            TlsOptions sentinelTls, CredentialsProvider sentinelCredentialsProvider) {
        Preconditions.isTrue(sentinels != null && !sentinels.isEmpty(), "Sentinels must not be empty");
        Preconditions.notEmpty(masterName, "Master name must not be empty");
        RdmaConnectionOptions opts = options != null ? options : RdmaConnectionOptions.defaults();
        String endpoints = sentinels.stream()
                .map(s -> s.host() + ":" + s.port())
                .collect(Collectors.joining(","));
        int pollMs = pollInterval != null ? Math.toIntExact(pollInterval.toMillis()) : 5000;
        int connMs = Math.toIntExact(opts.getConnectTimeout().toMillis());
        int ioMs = Math.toIntExact(opts.getIoTimeout().toMillis());
        RdmaConnectionOptions.Transport tr = opts.getTransport() == RdmaConnectionOptions.Transport.RDMA
                ? RdmaConnectionOptions.Transport.AUTO
                : opts.getTransport();
        TlsOptions effectiveTls = sentinelTls != null ? sentinelTls : opts.getTlsOptions();

        Arena arena = sentinelCredentialsProvider != null ? Arena.ofShared() : null;
        try {
            MemorySegment h = RdmaEngineNative.sentinelWatcherStart(endpoints, masterName, pollMs, connMs, ioMs,
                    tr.code(), sentinelUsername, sentinelPassword, effectiveTls, sentinelCredentialsProvider, arena);
            return new ValkeyRdmaSentinelWatcher(h, arena);
        } catch (Throwable t) {
            if (arena != null) {
                arena.close();
            }
            throw t;
        }
    }

    public long generation() {
        MemorySegment h = beginCall();
        try {
            return RdmaEngineNative.sentinelWatcherGeneration(h);
        } finally {
            endCall();
        }
    }

    public ValkeyRdmaSentinel.HostPort currentMaster() {
        MemorySegment h = beginCall();
        try {
            return RdmaEngineNative.sentinelWatcherGetMaster(h);
        } finally {
            endCall();
        }
    }

    public List<ValkeyRdmaSentinel.HostPort> replicas() {
        MemorySegment h = beginCall();
        try {
            return RdmaEngineNative.sentinelWatcherGetReplicas(h);
        } finally {
            endCall();
        }
    }

    public void refresh() {
        MemorySegment h = beginCall();
        try {
            int rc = RdmaEngineNative.sentinelWatcherRefresh(h);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Sentinel watcher refresh failed");
            }
        } finally {
            endCall();
        }
    }

    private MemorySegment beginCall() {
        synchronized (lifecycleLock) {
            if (closing || destroyed || handle == null) {
                throw new RdmaException("ValkeyRdmaSentinelWatcher is closed");
            }
            inFlight++;
            return handle;
        }
    }

    private void endCall() {
        MemorySegment toStop = null;
        Arena arenaToClose = null;
        synchronized (lifecycleLock) {
            inFlight--;
            if (closing && inFlight == 0 && !destroyed) {
                destroyed = true;
                toStop = handle;
                handle = null;
                arenaToClose = upcallArena;
                upcallArena = null;
            }
        }
        if (toStop != null) {
            RdmaEngineNative.sentinelWatcherStop(toStop);
        }
        if (arenaToClose != null) {
            arenaToClose.close();
        }
    }

    @Override
    public void close() {
        MemorySegment toStop = null;
        Arena arenaToClose = null;
        synchronized (lifecycleLock) {
            if (closing) {
                return;
            }
            closing = true;
            if (inFlight == 0 && !destroyed) {
                destroyed = true;
                toStop = handle;
                handle = null;
                arenaToClose = upcallArena;
                upcallArena = null;
            }
        }
        if (toStop != null) {
            RdmaEngineNative.sentinelWatcherStop(toStop);
        }
        if (arenaToClose != null) {
            arenaToClose.close();
        }
    }

}
