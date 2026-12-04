/*-------------------------------------------------------------------------
 *
 * CommandListener.java
 *      Zero-overhead tracing & metrics SPI for Zettuce Java commands.
 *
 * BIG PICTURE
 * -----------
 * When no listener is configured on RdmaConnectionOptions (the default),
 * connections check a single `listener != null` branch and skip all timing
 * and context allocations completely. When a listener is attached, Zettuce
 * invokes `onCommandStart` -> `onCommandSuccess` / `onCommandError` outside
 * internal locks so Micrometer, OpenTelemetry, or LatencyHistogram recorders
 * can instrument every command and batch without blocking or leaking handles.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Tracing and observability SPI invoked around Valkey command and batch execution.
 *
 * @since 1.0
 */
public interface CommandListener {

    /** Immutable metadata describing a single command or pipelined batch invocation. */
    record CommandContext(
            String command,
            String host,
            int port,
            RdmaConnectionOptions.Transport transport,
            boolean batch,
            int batchSize) {
    }

    /**
     * Called immediately before dispatching a command or batch.
     *
     * @param context invocation metadata
     * @return optional opaque correlation token (e.g. an OpenTelemetry Span) passed back on completion
     */
    default Object onCommandStart(CommandContext context) {
        return null;
    }

    /**
     * Called after a command or batch succeeds.
     *
     * @param context invocation metadata
     * @param token opaque token returned by {@link #onCommandStart(CommandContext)}
     * @param durationNanos elapsed wall-clock latency in nanoseconds
     */
    default void onCommandSuccess(CommandContext context, Object token, long durationNanos) {
    }

    /**
     * Called after a command or batch fails with a server or transport exception.
     *
     * @param context invocation metadata
     * @param token opaque token returned by {@link #onCommandStart(CommandContext)}
     * @param durationNanos elapsed wall-clock latency in nanoseconds
     * @param error the thrown exception
     */
    default void onCommandError(CommandContext context, Object token, long durationNanos, Throwable error) {
    }

    /**
     * Built-in zero-dependency {@link CommandListener} that records per-command and global latency distributions into
     * lock-free {@link LatencyHistogram} instances.
     */
    final class LatencyRecorder implements CommandListener {

        private final LatencyHistogram globalHistogram = new LatencyHistogram();
        private final ConcurrentHashMap<String, LatencyHistogram> perCommand = new ConcurrentHashMap<>();
        private final LongAdder totalErrors = new LongAdder();

        @Override
        public void onCommandSuccess(CommandContext context, Object token, long durationNanos) {
            globalHistogram.recordNanos(durationNanos);
            if (context != null && context.command() != null) {
                String key = context.command().toUpperCase(Locale.ROOT);
                perCommand.computeIfAbsent(key, k -> new LatencyHistogram()).recordNanos(durationNanos);
            }
        }

        @Override
        public void onCommandError(CommandContext context, Object token, long durationNanos, Throwable error) {
            totalErrors.increment();
            globalHistogram.recordNanos(durationNanos);
            if (context != null && context.command() != null) {
                String key = context.command().toUpperCase(Locale.ROOT);
                perCommand.computeIfAbsent(key, k -> new LatencyHistogram()).recordNanos(durationNanos);
            }
        }

        /** Global histogram across all commands. */
        public LatencyHistogram globalHistogram() {
            return globalHistogram;
        }

        /** Histogram for a specific command name (case-insensitive), or {@code null} if unseen. */
        public LatencyHistogram histogramFor(String command) {
            if (command == null) {
                return null;
            }
            return perCommand.get(command.toUpperCase(Locale.ROOT));
        }

        /** Immutable snapshot of all per-command histograms recorded so far. */
        public Map<String, LatencyHistogram.Snapshot> snapshotByCommand() {
            Map<String, LatencyHistogram.Snapshot> out = new LinkedHashMap<>();
            for (Map.Entry<String, LatencyHistogram> e : perCommand.entrySet()) {
                out.put(e.getKey(), e.getValue().snapshot());
            }
            return Collections.unmodifiableMap(out);
        }

        /** Total failed command invocations recorded. */
        public long totalErrors() {
            return totalErrors.sum();
        }

        /** Reset all recorded histograms and error counters. */
        public void reset() {
            globalHistogram.reset();
            for (LatencyHistogram h : perCommand.values()) {
                h.reset();
            }
            totalErrors.reset();
        }

    }

}
