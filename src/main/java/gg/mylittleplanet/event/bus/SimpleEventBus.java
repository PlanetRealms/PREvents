/*
 * This file is part of event, licensed under the MIT License.
 *
 * Copyright (c) 2021-2023 Seiama
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
package gg.mylittleplanet.event.bus;

import gg.mylittleplanet.event.*;
import gg.mylittleplanet.event.registry.EventRegistry;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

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
    public CompletableFuture<Void> post(final @NotNull E event, final @NotNull OptionalInt order) {
        @SuppressWarnings("unchecked") final Class<? extends E> type = (Class<? extends E>) event.getClass();
        final List<EventSubscription<? super E, ?>> subscriptions = this.registry.subscriptions(type);

        if (subscriptions.isEmpty())
            return CompletableFuture.failedFuture(new IllegalStateException("No subscriber for " + event.getClass()));

        final List<CompletableFuture<?>> futures = new ArrayList<>();
        for (final EventSubscription<? super E, ?> subscription : subscriptions) {
            if (this.accepts(subscription, event, order)) {
                try {
                    futures.add(subscription.subscriber().onEvent(event));
                } catch (final Throwable t) {
                    this.exceptions.eventExceptionCaught(this, subscription, event, t);
                    // We return a failed future so the network listener knows something broke
                    return CompletableFuture.failedFuture(t);
                }
            }
        }

        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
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
