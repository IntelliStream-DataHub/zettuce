package ai.intellistream.zettuce.observability;

import ai.intellistream.zettuce.CommandListener;
import java.util.List;
import java.util.Objects;

/**
 * Fans out {@link CommandListener} callbacks to multiple listeners (for example, combining
 * {@link ZettuceMicrometerBinder}, {@link ZettuceOpenTelemetryListener}, and {@link CommandListener.LatencyRecorder}).
 * <p>
 * Each delegate is isolated so an exception thrown by one listener never prevents sibling listeners from starting or
 * closing their spans/timers.
 *
 * @since 1.0
 */
public final class CompositeCommandListener implements CommandListener {

    private final CommandListener[] listeners;

    public CompositeCommandListener(CommandListener... listeners) {
        Objects.requireNonNull(listeners, "listeners must not be null");
        this.listeners = listeners.clone();
        for (CommandListener l : this.listeners) {
            Objects.requireNonNull(l, "listener element must not be null");
        }
    }

    public CompositeCommandListener(List<CommandListener> listeners) {
        this(Objects.requireNonNull(listeners, "listeners must not be null").toArray(CommandListener[]::new));
    }

    @Override
    public Object onCommandStart(CommandContext context) {
        Object[] tokens = new Object[listeners.length];
        for (int i = 0; i < listeners.length; i++) {
            try {
                tokens[i] = listeners[i].onCommandStart(context);
            } catch (Throwable ignored) {
                tokens[i] = null;
            }
        }
        return tokens;
    }

    @Override
    public void onCommandSuccess(CommandContext context, Object token, long durationNanos) {
        Object[] tokens = token instanceof Object[] arr ? arr : null;
        for (int i = 0; i < listeners.length; i++) {
            Object t = (tokens != null && i < tokens.length) ? tokens[i] : null;
            try {
                listeners[i].onCommandSuccess(context, t, durationNanos);
            } catch (Throwable ignored) {
            }
        }
    }

    @Override
    public void onCommandError(CommandContext context, Object token, long durationNanos, Throwable error) {
        Object[] tokens = token instanceof Object[] arr ? arr : null;
        for (int i = 0; i < listeners.length; i++) {
            Object t = (tokens != null && i < tokens.length) ? tokens[i] : null;
            try {
                listeners[i].onCommandError(context, t, durationNanos, error);
            } catch (Throwable ignored) {
            }
        }
    }

}
