package gg.mylittleplanet.event.impl.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import gg.mylittleplanet.event.EventConfig;
import org.jetbrains.annotations.NotNull;

/**
 * Config for {@link RabbitEvent}.
 * All the values need to be specified in order
 * to create a valid exchange and consumer queues in RabbitMQ
 *
 * @param <E> Event type
 */
public interface RabbitEventConfig<E extends RabbitEvent> extends EventConfig {
    @NotNull String exchangeName();
    @NotNull BuiltinExchangeType exchangeType();
    @NotNull AMQP.BasicProperties properties();
}