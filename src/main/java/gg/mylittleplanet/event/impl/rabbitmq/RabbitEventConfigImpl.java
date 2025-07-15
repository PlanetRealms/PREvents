
package gg.mylittleplanet.event.impl.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import gg.mylittleplanet.event.EventConfig;
import org.jetbrains.annotations.NotNull;

import java.util.Objects;

/**
 * Implementation for {@link RabbitEventConfig}.
 *
 * @param <E> Event type
 */
public record RabbitEventConfigImpl<E extends RabbitEvent>(
    int order,
    boolean acceptsCancelled,
    boolean exact,
    @NotNull String exchangeName,
    @NotNull BuiltinExchangeType exchangeType,
    @NotNull AMQP.BasicProperties properties
) implements RabbitEventConfig<E> {

    @Override
    public @NotNull EventConfig order(final int order) {
        return new RabbitEventConfigImpl<>(order, this.acceptsCancelled, this.exact, this.exchangeName, this.exchangeType,  this.properties);
    }

    @Override
    public @NotNull EventConfig acceptsCancelled(final boolean acceptsCancelled) {
        return new RabbitEventConfigImpl<>(this.order, acceptsCancelled, this.exact, this.exchangeName, this.exchangeType, this.properties);
    }

    @Override
    public @NotNull EventConfig exact(final boolean exact) {
        return new RabbitEventConfigImpl<>(this.order, this.acceptsCancelled, exact, this.exchangeName, this.exchangeType, this.properties);
    }

    /**
     * Creates a new builder.
     *
     * @return a new builder
     * @param <E> Event type
     */
    public static <E extends RabbitEvent> @NotNull Builder<E> builder() {
        return new Builder<>();
    }

    /**
     * Builder for {@link RabbitEventConfigImpl}.
     *
     * @param <E> Event type
     */
    public static final class Builder<E extends RabbitEvent> {
        private int order = EventConfig.DEFAULT_ORDER;
        private boolean acceptsCancelled = EventConfig.DEFAULT_ACCEPTS_CANCELLED;
        private boolean exact = EventConfig.DEFAULT_EXACT;
        private String exchangeName = null;
        private BuiltinExchangeType exchangeType = BuiltinExchangeType.DIRECT;
        private AMQP.BasicProperties properties = null;

        /**
         * Sets the post order.
         *
         * @param order the post order
         * @return {@code this}
         */
        public @NotNull Builder<E> order(final int order) {
            this.order = order;
            return this;
        }

        /**
         * Sets if cancelled events are accepted.
         *
         * @param acceptsCancelled if cancelled events are accepted
         * @return {@code this}
         */
        public @NotNull Builder<E> acceptsCancelled(final boolean acceptsCancelled) {
            this.acceptsCancelled = acceptsCancelled;
            return this;
        }

        /**
         * Sets if only the exact event type is accepted.
         *
         * @param exact if only the exact event type is accepted
         * @return {@code this}
         */
        public @NotNull Builder<E> exact(final boolean exact) {
            this.exact = exact;
            return this;
        }

        /**
         * Sets the exchange name.
         *
         * @param exchangeName the exchange name
         * @return {@code this}
         */
        public @NotNull Builder<E> exchangeName(final @NotNull String exchangeName) {
            this.exchangeName = exchangeName;
            return this;
        }

        /**
         * Sets the exchange type.
         *
         * @param exchangeType the exchange type
         * @return {@code this}
         */
        public @NotNull Builder<E> exchangeType(final @NotNull BuiltinExchangeType exchangeType) {
            this.exchangeType = exchangeType;
            return this;
        }

        /**
         * Sets the AMQP basic properties.
         *
         * @param properties the basic properties
         * @return {@code this}
         */
        public @NotNull Builder<E> properties(final @NotNull AMQP.BasicProperties properties) {
            this.properties = properties;
            return this;
        }

        /**
         * Builds the {@link RabbitEventConfigImpl}.
         *
         * @return the built config
         */
        public @NotNull RabbitEventConfigImpl<E> build() {
            Objects.requireNonNull(this.exchangeName, "exchangeName");
            Objects.requireNonNull(this.properties, "properties");
            return new RabbitEventConfigImpl<>(
                this.order,
                this.acceptsCancelled,
                this.exact,
                this.exchangeName,
                this.exchangeType,
                this.properties
            );
        }
    }
}

