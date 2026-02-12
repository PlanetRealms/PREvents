package gg.mylittleplanet.event;

import org.jetbrains.annotations.NotNull;

public interface EventSubscription<E, S extends EventSubscriber<? super E, ?>> {
    @NotNull Class<E> event();
    @NotNull EventConfig config();
    @NotNull S subscriber();
    void dispose();
}
