package com.planetrealms.event.registry;

import com.planetrealms.event.EventConfig;
import com.planetrealms.event.EventSubscriber;
import com.planetrealms.event.EventSubscription;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEvent;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEventSubscriber;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.function.Predicate;

/**
 * A simple implementation of an event registry.
 *
 * @param <E> the base event type
 */
public class SimpleEventRegistry<E> implements EventRegistry<E> {

    private static final Comparator<EventSubscription<?, ?>> ORDER_COMPARATOR =
            Comparator.comparingInt(subscription -> subscription.config().order());

    private final Map<Class<? extends E>, Collection<? extends Class<?>>> classes = new HashMap<>();
    private final Map<Class<? extends E>, List<EventSubscription<? super E, ?>>> unbaked = new HashMap<>();
    private final Map<Class<? extends E>, List<EventSubscription<? super E, ?>>> baked = new HashMap<>();
    private final Object lock = new Object();
    private final Class<E> type;

    public SimpleEventRegistry(final @NotNull Class<E> type) {
        this.type = type;
    }

    @SuppressWarnings("unchecked")
    private static <T extends U, U> @Nullable List<U> yayGenerics(final List<T> list) {
        return (List<U>) list;
    }

    @Override
    public @NotNull Class<E> type() {
        return this.type;
    }

    @Override
    public <T extends E> @NotNull EventSubscription<T, EventSubscriber<? super T, ?>> subscribe(
            final @NotNull Class<T> event,
            final @NotNull EventConfig config,
            final @NotNull EventSubscriber<? super T, ?> subscriber) {

        // RPC requests must have an RPC handler; normal event subscribers cannot produce a reply.
        final boolean isRpcEvent = RPCEvent.class.isAssignableFrom(event);
        final boolean isRpcSubscriber = subscriber instanceof RPCEventSubscriber<?>;
        if (isRpcEvent != isRpcSubscriber) {
            throw new IllegalArgumentException(
                    "Subscriber type does not match event type " + event.getName()
                            + ": RPC events require RPCEventSubscriber and other events require EventSubscriber"
            );
        }

        final SimpleEventSubscription<T> subscription =
                new SimpleEventSubscription<>(event, config, subscriber, this::dispose);

        synchronized (this.lock) {
            final List<EventSubscription<? super T, ?>> subscriptions =
                    yayGenerics(this.unbaked.computeIfAbsent(event, key -> new ArrayList<>()));
            subscriptions.add(subscription);
            this.baked.clear();
        }
        return subscription;
    }

    private <T extends E> void dispose(final SimpleEventSubscription<T> subscription) {
        synchronized (this.lock) {
            final @Nullable List<EventSubscription<? super T, ?>> subscriptions =
                    yayGenerics(this.unbaked.get(subscription.event()));
            if (subscriptions != null) {
                subscriptions.remove(subscription);
                this.baked.clear();
            }
        }
    }

    @Override
    public void unsubscribeIf(final @NotNull Predicate<EventSubscription<? super E, ?>> predicate) {
        synchronized (this.lock) {
            boolean removedAny = false;
            for (final List<EventSubscription<? super E, ?>> subscriptions : this.unbaked.values()) {
                removedAny |= subscriptions.removeIf(predicate);
            }
            if (removedAny) {
                this.baked.clear();
            }
        }
    }

    @Override
    public @NotNull List<@NotNull EventSubscription<? super E, ?>> subscriptions(
            final @NotNull Class<? extends E> event) {
        synchronized (this.lock) {
            return this.baked.computeIfAbsent(event, this::computeSubscriptions);
        }
    }

    private List<EventSubscription<? super E, ?>> computeSubscriptions(final Class<? extends E> event) {
        final List<EventSubscription<? super E, ?>> subscriptions = new ArrayList<>();
        final Collection<? extends Class<?>> types = this.classes.computeIfAbsent(event, this::findClasses);
        for (final Class<?> type : types) {
            subscriptions.addAll(this.unbaked.getOrDefault(type, Collections.emptyList()));
        }
        subscriptions.sort(ORDER_COMPARATOR);
        return subscriptions;
    }

    private Collection<? extends Class<?>> findClasses(final Class<?> type) {
        final Collection<? extends Class<?>> classes = Internals.ancestors(type);
        classes.removeIf(klass -> !this.type.isAssignableFrom(klass));
        return classes;
    }
}