package gg.mylittleplanet.event.impl.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import gg.mylittleplanet.event.EventConfig;
import org.jetbrains.annotations.NotNull;

/**
 * Implementation for {@link RabbitEventConfig}.
 */
public record RabbitEventConfigImpl (
        int order,
        boolean acceptsCancelled,
        boolean exact,
        @NotNull BuiltinExchangeType exchangeType,
        @NotNull AMQP.BasicProperties properties
) implements RabbitEventConfig {
    static final RabbitEventConfigImpl DEFAULTS = new RabbitEventConfigImpl(
            DEFAULT_ORDER,
            DEFAULT_ACCEPTS_CANCELLED,
            DEFAULT_EXACT,
            BuiltinExchangeType.FANOUT,
            new AMQP.BasicProperties().builder()
                    .contentType("application/json")
                    .expiration("10000") // 10 seconds
                    .build()
    );

    /**
     * Creates a new builder.
     *
     * @param <E> Event type
     * @return a new builder
     */
    public static <E extends RabbitEvent> @NotNull Builder<E> builder() {
        return new Builder<>();
    }

    @Override
    public @NotNull EventConfig order(final int order) {
        return new RabbitEventConfigImpl(order, this.acceptsCancelled, this.exact, this.exchangeType, this.properties);
    }

    @Override
    public @NotNull EventConfig acceptsCancelled(final boolean acceptsCancelled) {
        return new RabbitEventConfigImpl(this.order, acceptsCancelled, this.exact, this.exchangeType, this.properties);
    }

    @Override
    public @NotNull EventConfig exact(final boolean exact) {
        return new RabbitEventConfigImpl(this.order, this.acceptsCancelled, exact, this.exchangeType, this.properties);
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
        private BuiltinExchangeType exchangeType = BuiltinExchangeType.FANOUT;
        private AMQP.BasicProperties properties = new AMQP.BasicProperties().builder()
                .contentType("application/json")
                .expiration("10000") // 10 seconds
                .build();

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
        public @NotNull RabbitEventConfigImpl build() {
            return new RabbitEventConfigImpl(
                    this.order,
                    this.acceptsCancelled,
                    this.exact,
                    this.exchangeType,
                    this.properties
            );
        }
    }
}

