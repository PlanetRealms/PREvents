package com.planetrealms.event.impl.rabbitmq.rpc;

/**
 * A remote request handler rejected or failed to process a request.
 */
public final class RemoteRequestException extends RuntimeException {

    public RemoteRequestException(final String message) {
        super(message);
    }
}
