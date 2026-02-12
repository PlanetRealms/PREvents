package gg.mylittleplanet.event;

import org.jetbrains.annotations.NotNull;

/**
 * A functional interface representing an object that can handle a given type of event.
 *
 * @param <E> the event type
 */
@FunctionalInterface
public interface EventSubscriber<E, R> {
    /**
     * Invokes this event consumer.
     *
     * @param event the event
     * @throws Throwable if an exception is thrown
     */
    R onEvent(final @NotNull E event) throws Throwable;
}