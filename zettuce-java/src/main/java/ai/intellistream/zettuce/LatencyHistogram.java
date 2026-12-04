/*-------------------------------------------------------------------------
 *
 * LatencyHistogram.java
 *      Zero-dependency, lock-free HDR-style log-linear latency histogram.
 *
 * BIG PICTURE
 * -----------
 * Tracks command latencies from 100 ns up to >60 s (107.3 s upper bucket +
 * overflow bucket) in a fixed-size 833-element AtomicLongArray (~6.5 KB) with
 * ZERO heap allocations on the hot `recordNanos()` path and <= 3.125% worst-
 * case bucket width error across 9 orders of magnitude.
 *
 * CONCURRENCY
 * -----------
 * `recordNanos()` is wait-free on bucket increments (single `getAndIncrement`
 * + `LongAdder` sum + lock-free CAS min/max). `snapshot()` sums the captured
 * bucket counts array directly so percentile ranks are always self-consistent
 * with the snapshot's `count` even under heavy concurrent writes.
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Lock-free, fixed-footprint log-linear latency histogram (100 ns to &gt;60 s dynamic range, zero allocation on
 * {@link #recordNanos(long)}).
 *
 * @since 1.0
 */
public final class LatencyHistogram {

    static final long TICK_NANOS = 100L;
    static final int SUB_BUCKETS = 64;
    static final int HALF_SUB = 32;
    static final int GROUPS = 24; // covers up to (64 << 24) - 1 = 1,073,741,823 ticks (~107.37 s)
    static final int OVERFLOW_BUCKET = SUB_BUCKETS + GROUPS * HALF_SUB; // 832
    static final int TOTAL_BUCKETS = OVERFLOW_BUCKET + 1; // 833

    private final AtomicLongArray buckets = new AtomicLongArray(TOTAL_BUCKETS);
    private final LongAdder sumNanos = new LongAdder();
    private final AtomicLong minNanos = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong maxNanos = new AtomicLong(0L);

    /** Immutable point-in-time percentile snapshot of a {@link LatencyHistogram}. */
    public record Snapshot(
            long count,
            long minNanos,
            long maxNanos,
            double meanNanos,
            long p50Nanos,
            long p90Nanos,
            long p99Nanos,
            long p999Nanos,
            long p9999Nanos) {

        public double p50Micros() {
            return p50Nanos / 1_000.0;
        }

        public double p90Micros() {
            return p90Nanos / 1_000.0;
        }

        public double p99Micros() {
            return p99Nanos / 1_000.0;
        }

        public double p999Micros() {
            return p999Nanos / 1_000.0;
        }

        public double p9999Micros() {
            return p9999Nanos / 1_000.0;
        }

        public double maxMicros() {
            return maxNanos / 1_000.0;
        }

        public double meanMicros() {
            return meanNanos / 1_000.0;
        }
    }

    public LatencyHistogram() {
    }

    /** Record a single latency observation in nanoseconds (negative values are clamped to 0). */
    public void recordNanos(long nanos) {
        long clamped = nanos < 0L ? 0L : nanos;
        int idx = bucketIndex(clamped);
        buckets.getAndIncrement(idx);
        sumNanos.add(clamped);
        updateMin(clamped);
        updateMax(clamped);
    }

    /** Record a single latency observation from a {@link Duration}. */
    public void record(Duration duration) {
        if (duration != null) {
            recordNanos(duration.toNanos());
        }
    }

    private void updateMin(long val) {
        long cur = minNanos.get();
        while (val < cur) {
            if (minNanos.compareAndSet(cur, val)) {
                return;
            }
            cur = minNanos.get();
        }
    }

    private void updateMax(long val) {
        long cur = maxNanos.get();
        while (val > cur) {
            if (maxNanos.compareAndSet(cur, val)) {
                return;
            }
            cur = maxNanos.get();
        }
    }

    static int bucketIndex(long nanos) {
        long ticks = nanos / TICK_NANOS;
        if (ticks < SUB_BUCKETS) {
            return (int) ticks;
        }
        int msb = 63 - Long.numberOfLeadingZeros(ticks); // >= 6
        int group = msb - 5; // >= 1
        if (group > GROUPS) {
            return OVERFLOW_BUCKET;
        }
        int sub = (int) ((ticks >>> group) - HALF_SUB);
        return SUB_BUCKETS + (group - 1) * HALF_SUB + sub;
    }

    static long bucketMidpointNanos(int bucket, long observedMaxNanos) {
        if (bucket >= OVERFLOW_BUCKET) {
            return observedMaxNanos;
        }
        if (bucket < SUB_BUCKETS) {
            long low = bucket * TICK_NANOS;
            return Math.min(observedMaxNanos, low + (TICK_NANOS / 2L));
        }
        int offset = bucket - SUB_BUCKETS;
        int group = (offset / HALF_SUB) + 1;
        int sub = offset % HALF_SUB;
        long lowTicks = ((long) HALF_SUB + sub) << group;
        long widthTicks = 1L << group;
        long midTicks = lowTicks + (widthTicks >>> 1);
        long midNanos = midTicks * TICK_NANOS;
        return Math.min(observedMaxNanos, midNanos);
    }

    /** Capture an immutable point-in-time snapshot of percentiles and summary statistics. */
    public Snapshot snapshot() {
        long[] snap = new long[TOTAL_BUCKETS];
        long total = 0L;
        for (int i = 0; i < TOTAL_BUCKETS; i++) {
            long c = buckets.get(i);
            snap[i] = c;
            total += c;
        }
        if (total == 0L) {
            return new Snapshot(0L, 0L, 0L, 0.0, 0L, 0L, 0L, 0L, 0L);
        }
        long min = minNanos.get();
        long max = maxNanos.get();
        if (min == Long.MAX_VALUE) {
            min = 0L;
        }
        if (max < min) {
            max = min;
        }
        long sum = sumNanos.sum();
        double mean = (double) sum / (double) total;
        long p50 = clampToBounds(percentileFrom(snap, total, 0.50, max), min, max);
        long p90 = clampToBounds(percentileFrom(snap, total, 0.90, max), min, max);
        long p99 = clampToBounds(percentileFrom(snap, total, 0.99, max), min, max);
        long p999 = clampToBounds(percentileFrom(snap, total, 0.999, max), min, max);
        long p9999 = clampToBounds(percentileFrom(snap, total, 0.9999, max), min, max);
        return new Snapshot(total, min, max, mean, p50, p90, p99, p999, p9999);
    }

    /** Compute an arbitrary percentile {@code p} in {@code [0.0, 1.0]} in nanoseconds. */
    public long percentileNanos(double p) {
        if (Double.isNaN(p) || p < 0.0 || p > 1.0) {
            throw new IllegalArgumentException("percentile p must be in [0.0, 1.0], got " + p);
        }
        long[] snap = new long[TOTAL_BUCKETS];
        long total = 0L;
        for (int i = 0; i < TOTAL_BUCKETS; i++) {
            long c = buckets.get(i);
            snap[i] = c;
            total += c;
        }
        if (total == 0L) {
            return 0L;
        }
        long min = minNanos.get();
        long max = maxNanos.get();
        if (min == Long.MAX_VALUE) {
            min = 0L;
        }
        if (max < min) {
            max = min;
        }
        return clampToBounds(percentileFrom(snap, total, p, max), min, max);
    }

    private static long clampToBounds(long v, long min, long max) {
        if (v < min) {
            return min;
        }
        if (v > max) {
            return max;
        }
        return v;
    }

    private static long percentileFrom(long[] snap, long total, double p, long observedMax) {
        long targetRank = Math.max(1L, (long) Math.ceil(p * (double) total));
        long cumulative = 0L;
        for (int i = 0; i < TOTAL_BUCKETS; i++) {
            cumulative += snap[i];
            if (cumulative >= targetRank) {
                return bucketMidpointNanos(i, observedMax);
            }
        }
        return observedMax;
    }

    /** Reset all buckets and summary counters to zero. */
    public void reset() {
        for (int i = 0; i < TOTAL_BUCKETS; i++) {
            buckets.set(i, 0L);
        }
        sumNanos.reset();
        minNanos.set(Long.MAX_VALUE);
        maxNanos.set(0L);
    }

}
