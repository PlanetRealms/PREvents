package com.planetrealms.event.impl.rabbitmq.rpc;

/**
 * Indicates that the remote RPC handler could not process a request.
 */
public final class RemoteRPCException extends RuntimeException {

    public RemoteRPCException(final String message) {
        super(message);
    }
}
