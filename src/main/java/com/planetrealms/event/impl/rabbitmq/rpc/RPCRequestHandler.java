package com.planetrealms.event.impl.rabbitmq.rpc;

import org.jetbrains.annotations.NotNullByDefault;

import java.util.concurrent.CompletionStage;

/**
 * Handles an RPC request and returns its response directly, without a response-event wrapper.
 */
@FunctionalInterface
@NotNullByDefault
public interface RPCRequestHandler<Q extends RPCRequest<R>, R> {

    CompletionStage<R> handle(Q request) throws Throwable;
}
