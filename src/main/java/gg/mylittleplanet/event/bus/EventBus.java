package gg.mylittleplanet.event.bus;

import gg.mylittleplanet.event.EventSubscription;
import org.jetbrains.annotations.NotNull;

import java.util.OptionalInt;

/**
 * An event bus.
 *
 * @param <E> the base event type
 */
public interface EventBus<E> {
    /**
     * Posts an event to all registered subscribers.
     *
     * @param event the event
     */
    default void post(final @NotNull E event) {
        this.post(event, OptionalInt.empty());
    }

    /**
     * Posts an event to all registered subscribers at the order provided in {@code order}.
     *
     * @param event the event
     * @param order the order
     */
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    void post(final @NotNull E event, final @NotNull OptionalInt order);

    /**
     * An event exception handler.
     */
    @FunctionalInterface
    interface EventExceptionHandler {
        /**
         * Handles a caught exception.
         *
         * @param bus          the event bus
         * @param subscription the event subscription
         * @param event        the event
         * @param throwable    the exception
         * @param <E>          the event type
         */
        <E> void eventExceptionCaught(final @NotNull EventBus<? super E> bus,
                                      final @NotNull EventSubscription<? super E, ?> subscription,
                                      final @NotNull E event,
                                      final @NotNull Throwable throwable);
    }
}
