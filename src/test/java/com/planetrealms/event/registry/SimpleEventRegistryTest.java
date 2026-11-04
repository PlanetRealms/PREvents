package com.planetrealms.event.registry;

import com.planetrealms.event.EventSubscriber;
import com.planetrealms.event.impl.rabbitmq.RabbitEvent;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEvent;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCEventSubscriber;
import com.planetrealms.event.impl.rabbitmq.rpc.RPCResponse;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class SimpleEventRegistryTest {

    @Test
    void rpcEventsRequireRpcSubscribers() {
        final SimpleEventRegistry<RabbitEvent> registry = new SimpleEventRegistry<>(RabbitEvent.class);
        final EventSubscriber<TestRequest, Void> incorrect = event -> null;
        final RPCEventSubscriber<TestRequest> correct = event ->
                CompletableFuture.completedFuture(RPCResponse.forEvent(event, "ok"));

        assertThrows(IllegalArgumentException.class,
                () -> registry.subscribe(TestRequest.class, incorrect));
        assertDoesNotThrow(() -> registry.subscribe(TestRequest.class, correct));
    }

    @Test
    @SuppressWarnings({"rawtypes", "unchecked"})
    void notificationsRejectRpcSubscribers() {
        final SimpleEventRegistry<RabbitEvent> registry = new SimpleEventRegistry<>(RabbitEvent.class);
        final RPCEventSubscriber<TestRequest> incorrect = event ->
                CompletableFuture.completedFuture(RPCResponse.forEvent(event, "ok"));

        assertThrows(IllegalArgumentException.class,
                () -> registry.subscribe(TestNotification.class, (EventSubscriber) incorrect));
        assertDoesNotThrow(() -> registry.subscribe(TestNotification.class,
                (EventSubscriber<TestNotification, Void>) event -> null));
    }

    public static final class TestNotification implements RabbitEvent {
        @Override
        public String getOriginServerId() {
            return "server";
        }
    }

    public static final class TestRequest implements RPCEvent<String> {
        @Override
        public String getOriginServerId() {
            return "server";
        }

        @Override
        public Type getResponseType() {
            return String.class;
        }
    }
}
