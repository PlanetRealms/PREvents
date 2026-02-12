package gg.mylittleplanet.event.impl.rabbitmq.rpc;

import gg.mylittleplanet.event.EventSubscription;

public interface RPCEventSubscription<E extends RPCEvent<R>, R>
        extends EventSubscription<E, RPCEventSubscriber<? super E>> {
}
