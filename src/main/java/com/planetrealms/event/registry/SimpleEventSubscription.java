package com.planetrealms.event.registry;

import com.planetrealms.event.EventConfig;
import com.planetrealms.event.EventSubscriber;
import com.planetrealms.event.EventSubscription;
import org.jetbrains.annotations.NotNull;

import java.util.StringJoiner;
import java.util.function.Consumer;

/**
 * A simple implementation of an event subscription.
 *
 * @param <T> the event type
 */
public class SimpleEventSubscription<T> implements EventSubscription<T, EventSubscriber<? super T, ?>> {
    private final Class<T> event;
    private final EventConfig config;
    private final EventSubscriber<? super T, ?> subscriber;
    private final Consumer<SimpleEventSubscription<T>> disposer;

    SimpleEventSubscription(final Class<T> event,
                            final EventConfig config,
                            final EventSubscriber<? super T, ?> subscriber,
                            final Consumer<SimpleEventSubscription<T>> disposer) {
        this.event = event;
        this.config = config;
        this.subscriber = subscriber;
        this.disposer = disposer;
    }

    @Override
    public @NotNull Class<T> event() {
        return this.event;
    }

    @Override
    public @NotNull EventConfig config() {
        return this.config;
    }

    @Override
    public @NotNull EventSubscriber<? super T, ?> subscriber() {
        return this.subscriber;
    }

    @Override
    public void dispose() {
        this.disposer.accept(this);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", this.getClass().getSimpleName() + "[", "]")
                .add("event=" + this.event)
                .add("config=" + this.config)
                .add("subscriber=" + this.subscriber)
                .toString();
    }
}