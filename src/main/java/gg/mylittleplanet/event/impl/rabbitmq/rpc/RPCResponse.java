package gg.mylittleplanet.event.impl.rabbitmq.rpc;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.ToString;
import org.jetbrains.annotations.NotNull;

@ToString
@Getter
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class RPCResponse<R> {
    private final @NotNull Class<?> eventType;
    private final R response;

    public static <R> @NotNull RPCResponse<R> forEvent(@NotNull RPCEvent<R> event, R response) {
        return new RPCResponse<>(event.getClass(), response);
    }
}
