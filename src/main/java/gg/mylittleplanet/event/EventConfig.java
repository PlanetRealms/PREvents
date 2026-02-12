package gg.mylittleplanet.event;

import org.jetbrains.annotations.NotNull;

/**
 * Event configuration.
 */
public interface EventConfig {
    /**
     * The default value for {@link #order()}.
     */
    int DEFAULT_ORDER = 0;
    /**
     * The default value for {@link #acceptsCancelled()}.
     */
    boolean DEFAULT_ACCEPTS_CANCELLED = true;
    /**
     * The default value for {@link #exact()}.
     */
    boolean DEFAULT_EXACT = false;

    /**
     * Gets the default configuration.
     *
     * @return the default configuration
     */
    static @NotNull EventConfig defaults() {
        return EventConfigImpl.DEFAULTS;
    }

    /**
     * Creates a new configuration.
     *
     * @param order            the post order
     * @param acceptsCancelled if cancelled events are accepted
     * @param exact            if only the exact event type is accepted
     * @return a configuration
     */
    static @NotNull EventConfig of(
            final int order,
            final boolean acceptsCancelled,
            final boolean exact
    ) {
        return new EventConfigImpl(order, acceptsCancelled, exact);
    }

    /**
     * Creates a new builder.
     *
     * @return a new builder
     */
    static @NotNull Builder builder() {
        return new EventConfigImpl.BuilderImpl();
    }

    /**
     * Gets the post order.
     *
     * @return the post order
     */
    int order();

    /**
     * Sets the post order.
     *
     * @param order the post order
     * @return an {@link EventConfig}
     */
    @NotNull EventConfig order(final int order);

    /**
     * Gets if cancelled events are accepted.
     *
     * @return if cancelled events are accepted
     */
    boolean acceptsCancelled();

    /**
     * Sets if cancelled events are accepted.
     *
     * @param acceptsCancelled if cancelled events are accepted
     * @return an {@link EventConfig}
     */
    @NotNull EventConfig acceptsCancelled(final boolean acceptsCancelled);

    /**
     * Gets if only the exact event type is accepted.
     *
     * @return if only the exact event type is accepted
     */
    boolean exact();

    /**
     * Sets if only the exact event type is accepted.
     *
     * @param exact if only the exact event type is accepted
     * @return an {@link EventConfig}
     */
    @NotNull EventConfig exact(final boolean exact);

    /**
     * Builder.
     */
    interface Builder {
        /**
         * Sets the post order.
         *
         * @param order the post order
         * @return {@code this}
         */
        @NotNull Builder order(final int order);

        /**
         * Sets if cancelled events are accepted.
         *
         * @param acceptsCancelled if cancelled events are accepted
         * @return {@code this}
         */
        @NotNull Builder acceptsCancelled(final boolean acceptsCancelled);

        /**
         * Sets if only the exact event type is accepted.
         *
         * @param exact if only the exact event type is accepted
         * @return {@code this}
         */
        @NotNull Builder exact(final boolean exact);

        /**
         * Builds.
         *
         * @return an {@link EventConfig}
         */
        @NotNull EventConfig build();
    }
}
