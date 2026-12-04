package ai.intellistream.zettuce.observability;

import ai.intellistream.zettuce.CommandListener;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import java.util.Locale;
import java.util.Objects;

/**
 * OpenTelemetry {@link CommandListener} emitting standard {@link SpanKind#CLIENT} database spans for every Zettuce
 * command and pipelined batch.
 *
 * @since 1.0
 */
public final class ZettuceOpenTelemetryListener implements CommandListener {

    public static final String INSTRUMENTATION_NAME = "ai.intellistream.zettuce";

    private static final AttributeKey<String> DB_SYSTEM = AttributeKey.stringKey("db.system");
    private static final AttributeKey<String> DB_OPERATION_NAME = AttributeKey.stringKey("db.operation.name");
    private static final AttributeKey<Long> DB_OPERATION_BATCH_SIZE = AttributeKey.longKey("db.operation.batch.size");
    private static final AttributeKey<String> SERVER_ADDRESS = AttributeKey.stringKey("server.address");
    private static final AttributeKey<Long> SERVER_PORT = AttributeKey.longKey("server.port");
    private static final AttributeKey<String> ZETTUCE_TRANSPORT = AttributeKey.stringKey("zettuce.transport");

    private final Tracer tracer;

    public ZettuceOpenTelemetryListener(OpenTelemetry openTelemetry) {
        this(Objects.requireNonNull(openTelemetry, "openTelemetry must not be null")
                .getTracer(INSTRUMENTATION_NAME, resolveVersion()));
    }

    private static String resolveVersion() {
        Package pkg = ZettuceOpenTelemetryListener.class.getPackage();
        String v = pkg != null ? pkg.getImplementationVersion() : null;
        return (v != null && !v.isBlank()) ? v : "unknown";
    }

    public ZettuceOpenTelemetryListener(Tracer tracer) {
        this.tracer = Objects.requireNonNull(tracer, "tracer must not be null");
    }

    @Override
    public Object onCommandStart(CommandContext context) {
        if (context == null) {
            return null;
        }
        String op = context.command() != null ? context.command().toUpperCase(Locale.ROOT) : "UNKNOWN";
        String spanName = context.batch() ? "VALKEY BATCH" : op;
        SpanBuilder builder = tracer.spanBuilder(spanName)
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute(DB_SYSTEM, "valkey")
                .setAttribute(DB_OPERATION_NAME, op);
        if (context.host() != null) {
            builder.setAttribute(SERVER_ADDRESS, context.host());
        }
        if (context.port() > 0) {
            builder.setAttribute(SERVER_PORT, (long) context.port());
        }
        if (context.transport() != null) {
            builder.setAttribute(ZETTUCE_TRANSPORT, context.transport().name());
        }
        if (context.batch()) {
            builder.setAttribute(DB_OPERATION_BATCH_SIZE, (long) context.batchSize());
        }
        return builder.startSpan();
    }

    @Override
    public void onCommandSuccess(CommandContext context, Object token, long durationNanos) {
        if (token instanceof Span span) {
            span.end();
        }
    }

    @Override
    public void onCommandError(CommandContext context, Object token, long durationNanos, Throwable error) {
        if (token instanceof Span span) {
            if (error != null) {
                span.recordException(error);
                span.setStatus(StatusCode.ERROR, error.getMessage() != null ? error.getMessage() : error.getClass().getSimpleName());
            } else {
                span.setStatus(StatusCode.ERROR);
            }
            span.end();
        }
    }

}
