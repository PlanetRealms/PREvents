package com.planetrealms.event.impl.rabbitmq.rpc;

import org.jetbrains.annotations.NotNull;

import java.util.concurrent.CompletionStage;

/**
 * Handles an RPC request and returns its response directly, without a response-event wrapper.
 */
@FunctionalInterface
public interface RPCRequestHandler<Q extends RPCRequest<R>, R> {

    @NotNull CompletionStage<R> handle(@NotNull Q request) throws Throwable;
}
