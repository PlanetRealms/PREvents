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
## RPC rules and failures

- Use `post`, `postToServer`, or `postToGroup` only for fire-and-forget events that do **not** implement `RPCEvent`.
- Use `postToServerAndWaitForResponse` for an `RPCEvent<R>`; its destination must be a single server.
- Register exactly one `RPCEventSubscriber` for each concrete RPC event type. Register ordinary notifications with an ordinary `EventSubscriber`. Registrations with mismatched types are rejected.
- RPC replies are still serialized as the raw successful response, using `RPCEvent#getResponseType()`.
- When an RPC handler is missing or fails, the receiver sends a reply with `x-rpc-error: true` and a JSON string describing the error. The caller completes exceptionally with `RemoteRPCException`. Pending requests are removed on success, failure, cancellation, and timeout.

**Deployment note:** The error-reply header is new. Deploy both sender and receiver with this version together so every side understands failure replies; successful responses retain their existing JSON representation. The PREvents library intentionally does not define application-specific direction rules, which belong in PRProtocol.
