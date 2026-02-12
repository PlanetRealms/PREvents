package gg.mylittleplanet.event.bus;

import gg.mylittleplanet.event.Cancellable;
import gg.mylittleplanet.event.EventConfig;
import gg.mylittleplanet.event.EventSubscription;
import gg.mylittleplanet.event.registry.EventRegistry;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.OptionalInt;

/**
 * A simple implementation of an event bus.
 *
 * @param <E> the base event type
 */
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
public class SimpleEventBus<E> implements EventBus<E> {
    protected final @NotNull EventRegistry<E> registry;
    protected final @NotNull EventExceptionHandler exceptions;

    /**
     * Constructs a new {@code SimpleEventBus}.
     *
     * @param registry   the event registry
     * @param exceptions the event exception handler
     */
    public SimpleEventBus(final @NotNull EventRegistry<E> registry,
                          final @NotNull EventBus.EventExceptionHandler exceptions) {
        this.registry = registry;
        this.exceptions = exceptions;
    }

    @Override
    public void post(final @NotNull E event, final @NotNull OptionalInt order) {
        @SuppressWarnings("unchecked") final Class<? extends E> type = (Class<? extends E>) event.getClass();
        final List<EventSubscription<? super E, ?>> subscriptions = this.registry.subscriptions(type);
        if (subscriptions.isEmpty()) {
            return;
        }

        for (final EventSubscription<? super E, ?> subscription : subscriptions) {
            if (this.accepts(subscription, event, order)) {
                try {
                    subscription.subscriber().onEvent(event);
                } catch (final Throwable t) {
                    this.exceptions.eventExceptionCaught(this, subscription, event, t);
                }
            }
        }
    }

    @SuppressWarnings("RedundantIfStatement")
    protected boolean accepts(final EventSubscription<? super E, ?> subscription, final E event, final OptionalInt order) {
        final EventConfig config = subscription.config();

        if (config.exact()) {
            if (event.getClass() != subscription.event()) {
                return false;
            }
        }

        if (order.isPresent()) {
            if (config.order() != order.getAsInt()) {
                return false;
            }
        }

        if (!config.acceptsCancelled()) {
            if (this.currentlyCancelled(event)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Checks if {@code event} is cancelled.
     *
     * @param event the event
     * @return {@code true} if the event is cancelled, {@code false} otherwise
     */
    protected boolean currentlyCancelled(final E event) {
        return event instanceof Cancellable && ((Cancellable) event).cancelled();
    }
}
