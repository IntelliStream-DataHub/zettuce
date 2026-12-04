package ai.intellistream.zettuce.micronaut;

import ai.intellistream.zettuce.CommandListener;
import ai.intellistream.zettuce.ValkeyRdmaClient;
import ai.intellistream.zettuce.ValkeyRdmaPool;
import ai.intellistream.zettuce.ZettuceCodec;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.util.List;

/**
 * Micronaut bean factory wiring {@link ValkeyRdmaClient}, {@link ValkeyRdmaPool}, and {@link ZettuceTemplate}.
 *
 * @since 1.0
 */
@Factory
@Requires(property = "zettuce.enabled", notEquals = "false")
public final class ZettuceFactory {

    @Singleton
    public ValkeyRdmaClient valkeyRdmaClient(ZettuceConfiguration config, List<CommandListener> commandListeners) {
        CommandListener combined = composeListeners(commandListeners);
        return ValkeyRdmaClient.create(config.getHost(), config.getPort(), config.toConnectionOptions(combined));
    }

    @Singleton
    @Bean(preDestroy = "close")
    public ValkeyRdmaPool valkeyRdmaPool(ValkeyRdmaClient client, ZettuceConfiguration config) {
        return client.createPool(Math.max(1, config.getPoolMaxSize()));
    }

    @Singleton
    public ZettuceTemplate<String, String> zettuceTemplate(ValkeyRdmaPool pool) {
        return new ZettuceTemplate<>(pool, ZettuceCodec.utf8());
    }

    static CommandListener composeListeners(List<CommandListener> listeners) {
        if (listeners == null || listeners.isEmpty()) {
            return null;
        }
        if (listeners.size() == 1) {
            return listeners.get(0);
        }
        CommandListener[] arr = listeners.toArray(CommandListener[]::new);
        return new CommandListener() {
            @Override
            public Object onCommandStart(CommandContext ctx) {
                Object[] tokens = new Object[arr.length];
                for (int i = 0; i < arr.length; i++) {
                    try {
                        tokens[i] = arr[i].onCommandStart(ctx);
                    } catch (Throwable ignored) {
                    }
                }
                return tokens;
            }

            @Override
            public void onCommandSuccess(CommandContext ctx, Object token, long durationNanos) {
                Object[] tokens = token instanceof Object[] t ? t : null;
                for (int i = 0; i < arr.length; i++) {
                    try {
                        arr[i].onCommandSuccess(ctx, tokens != null ? tokens[i] : null, durationNanos);
                    } catch (Throwable ignored) {
                    }
                }
            }

            @Override
            public void onCommandError(CommandContext ctx, Object token, long durationNanos, Throwable error) {
                Object[] tokens = token instanceof Object[] t ? t : null;
                for (int i = 0; i < arr.length; i++) {
                    try {
                        arr[i].onCommandError(ctx, tokens != null ? tokens[i] : null, durationNanos, error);
                    } catch (Throwable ignored) {
                    }
                }
            }
        };
    }

}
