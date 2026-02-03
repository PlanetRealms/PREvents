package gg.mylittleplanet.event.impl.rabbitmq;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public interface RabbitRequest<R extends RabbitEvent> extends RabbitEvent {
    /**
     * Sets the response for this request.
     * This will be called by the subscriber after processing is complete.
     */
    void setResponse(@NotNull R response);

    /**
     * Retrieves the response to be sent back via RabbitMQ.
     */
    @Nullable R getResponse();
}