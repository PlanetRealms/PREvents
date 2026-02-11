package gg.mylittleplanet.event.impl.rabbitmq.rcp.test;

import gg.mylittleplanet.event.impl.rabbitmq.rcp.RPCEventSubscriber;
import gg.mylittleplanet.event.impl.rabbitmq.rcp.RPCResponse;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.CompletableFuture;

public class RPCTestListener implements RPCEventSubscriber<RPCTestEvent> {

    @Override
    public @NotNull CompletableFuture<RPCResponse<?>> onEvent(@NotNull RPCTestEvent event) {
        return CompletableFuture.completedFuture(
                RPCResponse.forEvent(event, "dddd")
        );
    }
}
