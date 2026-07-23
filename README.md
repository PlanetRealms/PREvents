# PREvents

PREvents is a Java event system for both normal in-process events and RabbitMQ-based distributed events.

It gives you:

- a simple local event bus
- an event registry for subscriptions
- a RabbitMQ event bus for cross-server messaging
- RPC support for request/response messaging over RabbitMQ

## Modules

The main parts of PREvents are:

- `EventBus` / `SimpleEventBus` for normal application events
- `EventRegistry` / `SimpleEventRegistry` for managing subscriptions
- `RabbitEventBus` for distributed RabbitMQ events
- `RabbitManager` for RabbitMQ connection handling
- `RPCEvent`, `RPCResponse`, and `RPCEventSubscriber` for request/response messaging

## Local event bus example

Use `SimpleEventBus` when you just want to send events inside one application.

```java
EventRegistry<Event> eventRegistry = new SimpleEventRegistry<>(Event.class);

EventBus<Event> bus = new SimpleEventBus<>(eventRegistry, new EventBus.EventExceptionHandler() {
    @Override
    public <E> void eventExceptionCaught(
            @NotNull EventBus<? super E> bus,
            @NotNull EventSubscription<? super E, ?> subscription,
            @NotNull E event,
            @NotNull Throwable throwable
    ) {
        System.out.println("Exception caught in event bus: " + throwable.getMessage());
    }
});

bus.post(new Event());
```

## RabbitMQ event bus example

Use `RabbitEventBus` when you want to send events between services or servers.

```java
EventRegistry<RabbitEvent> eventRegistry = new SimpleEventRegistry<>(RabbitEvent.class);
RabbitManager rabbitManager = new RabbitManager(/* connection config */);
RabbitEventBus<RabbitEvent> rabbitBus = new RabbitEventBus<RabbitEvent>(/* details */);

eventRegistry.subscribe(RabbitEvent.class, event -> {
    System.out.println("Received RabbitEvent: " + event);
    return null;
});

rabbitBus.post(new RabbitEvent());
rabbitBus.postToGroup(new RabbitEvent(), "groupName");
rabbitBus.postToServer(new RabbitEvent(), "serverName");
```

## RPC example

PREvents also supports request/response style messaging over RabbitMQ.

```java
rabbitBus.postToServerAndWaitForResponse(new RPCEvent(), "serverName")
        .thenAccept(response -> {
            System.out.println("Received response: " + response);
        });
```