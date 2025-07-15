package gg.mylittleplanet.event.impl.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import gg.mylittleplanet.event.EventConfig;
import org.jetbrains.annotations.NotNull;

/**
 * Config for {@link RabbitEvent}.
 * All the values need to be specified in order
 * to create a valid exchange and consumer queues in RabbitMQ
 */
public interface RabbitEventConfig extends EventConfig {
    /**
     * Gets the exchange type.
     *
     * @return the exchange type
     */
     @NotNull BuiltinExchangeType exchangeType();

    /**
     * Gets the AMQP properties for the message.
     *
     * @return the AMQP properties
     */
    @NotNull AMQP.BasicProperties properties();

    /**
     * Gets the default configuration.
     * Uses "events" as the exchange name and default AMQP properties.
     *
     * @return the default configuration
     */
    static @NotNull RabbitEventConfig defaults() {
        return RabbitEventConfigImpl.DEFAULTS;
    }

    /**
     * Creates a new configuration.
     *
     * @param properties   the AMQP properties
     * @return a configuration
     */
    static @NotNull RabbitEventConfig of(
            final int order,
            final boolean acceptsCancelled,
            final boolean exact,
            final @NotNull BuiltinExchangeType exchangeType,
            final @NotNull AMQP.BasicProperties properties
    ) {
        return new RabbitEventConfigImpl(
                order,
                acceptsCancelled,
                exact,
                exchangeType,
                properties
        );
    }
}