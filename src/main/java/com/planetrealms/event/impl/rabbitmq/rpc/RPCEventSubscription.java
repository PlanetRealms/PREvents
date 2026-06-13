package com.planetrealms.event.impl.rabbitmq.rpc;

import com.planetrealms.event.EventSubscription;

public interface RPCEventSubscription<E extends RPCEvent<R>, R>
        extends EventSubscription<E, RPCEventSubscriber<? super E>> {
}
