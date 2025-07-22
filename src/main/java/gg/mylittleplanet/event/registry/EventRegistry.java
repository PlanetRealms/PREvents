package gg.mylittleplanet.event.registry;

import gg.mylittleplanet.event.EventConfig;
import gg.mylittleplanet.event.EventSubscriber;
import gg.mylittleplanet.event.EventSubscription;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.function.Predicate;

// FIXME not sure if this is correct. Used to be class based now needs to be string based
//  but keep the old class based methods
//   also need to change the implemtation so SimpleEventRegistry
/**
 * An event registry.
 *
 * @param <E> the base event type
 */
public interface EventRegistry<E> {
    /**
     * Gets the base event type.
     *
     * @return the base event type
     */
    @NotNull Class<E> type();

    /**
     * Determines whether the specified event has subscribers.
     *
     * @param eventType the event type identifier
     * @return whether the specified event has subscribers
     */
    default boolean subscribed(final @NotNull String eventType) {
        return !this.subscriptions(eventType).isEmpty();
    }

    /**
     * Registers the given {@code subscriber} to receive events, using the default {@link EventConfig configuration}.
     *
     * @param eventType  the event type identifier
     * @param subscriber the subscriber
     */
    default @NotNull EventSubscription<?> subscribe(final @NotNull String eventType,
                                                    final @NotNull EventSubscriber<?> subscriber) {
        return this.subscribe(eventType, EventConfig.defaults(), subscriber);
    }

    /**
     * Registers the given {@code subscriber} to receive events.
     *
     * @param eventType  the event type identifier
     * @param config     the event configuration
     * @param subscriber the subscriber
     */
    EventSubscription<?> subscribe(final @NotNull String eventType,
                                   final @NotNull EventConfig config,
                                   final @NotNull EventSubscriber<?> subscriber);

    /**
     * Removes subscriptions matching {@code predicate}.
     *
     * @param predicate the predicate used to determine which subscriptions to remove
     */
    void unsubscribeIf(final @NotNull Predicate<EventSubscription<? super E>> predicate);

    /**
     * Gets an unmodifiable list containing all subscriptions currently registered for events of type {@code eventType}.
     *
     * @param eventType the event type identifier
     * @return a list of all subscriptions for events of type {@code eventType}
     */
    @NotNull List<@NotNull EventSubscription<? super E>> subscriptions(final @NotNull String eventType);

    /**
     * Gets an unmodifiable list containing all subscriptions currently registered for events of type {@code event}.
     *
     * @return a list of all subscriptions for events of type {@code event}
     */
    @NotNull List<@NotNull EventSubscription<? super E>> subscriptions(final @NotNull Class<? extends E> event);

    default boolean subscribed(final @NotNull Class<? extends E> event) {
        return !this.subscriptions(event).isEmpty();
    }

    default <T extends E> @NotNull EventSubscription<T> subscribe(final @NotNull Class<T> event,
                                                                  final @NotNull EventSubscriber<? super T> subscriber) {
        return this.subscribe(event, EventConfig.defaults(), subscriber);
    }

    <T extends E> EventSubscription<T> subscribe(final @NotNull Class<T> event,
                                                 final @NotNull EventConfig config,
                                                 final @NotNull EventSubscriber<? super T> subscriber);
}