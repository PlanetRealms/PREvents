package gg.mylittleplanet.event.impl.rabbitmq.rpc;

import gg.mylittleplanet.event.EventSubscriber;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.CompletableFuture;

@FunctionalInterface
public interface RPCEventSubscriber<E extends RPCEvent<?>> extends EventSubscriber<E, CompletableFuture<RPCResponse<?>>> {

    @NotNull CompletableFuture<RPCResponse<?>> onEvent(final @NotNull E event) throws Throwable;
}