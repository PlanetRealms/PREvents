# Java Event System

**A flexible and extensible event bus system for Java, featuring a core in-memory event bus and a RabbitMQ integration for distributed messaging.**

---

This project provides a robust and flexible event-driven framework for Java applications. It includes a core event bus for in-application communication and a powerful integration with RabbitMQ to enable a distributed event-driven architecture. The system is designed to be easy to use, configure, and extend.

## Features

### Core Event System
*   **Publish-Subscribe Model:** A clean and simple event bus (`EventBus`) for posting events and subscribing to them.
*   **Event Registry:** A central registry (`EventRegistry`) for managing event subscriptions.
*   **Configurable Subscriptions:** Fine-tune subscription behavior using `EventConfig` with options for:
    *   `order`: Control the execution order of subscribers.
    *   `acceptsCancelled`: Decide whether a subscriber should receive events that have already been cancelled.
    *   `exact`: Specify if a subscriber should only receive events of the exact type it subscribed to, or also subtypes.
*   **Cancellable Events:** Events can implement the `Cancellable` interface, allowing subscribers to cancel them and prevent subsequent subscribers from receiving them.
*   **Simple Implementation:** `SimpleEventBus` and `SimpleEventRegistry` provide straightforward, in-memory implementations to get you started quickly.

### RabbitMQ Integration
*   **Distributed Events:** The `RabbitEventBus` allows you to publish events to a RabbitMQ exchange, distributing them across multiple services or applications.
*   **JSON Serialization:** Events are automatically serialized to JSON using Gson before being published.
*   **Message Consumption:** The `RabbitMQListener` listens to a queue, deserializes JSON messages back into event objects, and posts them to a local `EventBus`.
*   **Flexible Routing:** Use the `@RoutingKey` annotation on your event classes to specify a routing key, or let the system generate one automatically from the event's class name.
*   **RabbitMQ Configuration:** Easily configure RabbitMQ exchanges, queues, and message properties using `RabbitEventConfig`.

## Dependencies & Installation
Before using the library, please take note of its dependencies.

### RabbitMQ Client
The RabbitMQ AMQP Client (`amqp-client`) is a core part of this library's API. It is included automatically as an `api` dependency when you add this library to your project, so no extra action is needed.

### Gson (Required)
This library uses Gson for JSON serialization but **does not bundle it**. This gives you the flexibility to manage your own dependency versions and avoid conflicts.

**You must add the Gson dependency to your own project.**

#### For Gradle (`build.gradle.kts` - Kotlin DSL)
```kotlin
implementation("com.google.code.gson:gson:2.13.1")
```
#### For Gradle (`build.gradle` - Groovy DSL)
```groovy
implementation 'com.google.code.gson:gson:2.13.1'
```

## Usage
### Core Event System
1.  **Define an Event**
    Create your own event class by implementing the `Event` interface.

    ```java
    public class MyEvent implements Event {
        // Your event data
    }
    ```

2.  **Create an EventBus**
    Instantiate `SimpleEventRegistry` and `SimpleEventBus`.

    ```java
    EventRegistry<Event> registry = new SimpleEventRegistry<>(Event.class);
    EventBus<Event> eventBus = new SimpleEventBus<>(registry, (bus, subscription, event, throwable) -> {
        throwable.printStackTrace();
    });
    ```

3.  **Subscribe to the Event**
    Register a subscriber for your event.

    ```java
    registry.subscribe(MyEvent.class, event -> {
        System.out.println("MyEvent was received!");
    });
    ```

4.  **Post the Event**
    Post an instance of your event to the bus.

    ```java
    eventBus.post(new MyEvent());
    ```

### RabbitMQ Integration
1.  **Define a RabbitMQ Event**
    Create an event that implements the `RabbitEvent` interface. You can add a `@RoutingKey` annotation for custom routing keys, or let the system use the class name as the default routing key.
    It's preferred you let the system generate the routing key automatically to support listening to subtypes of the event.

    ```java
    @RoutingKey("my.custom.event")
    public class MyRabbitEvent implements RabbitEvent {
        // Your event data
    }
    ```

2.  **Configure and Create a `RabbitEventBus`**
    Set up the `RabbitEventBus` with a Gson instance and a RabbitMQ channel.

    ```java
    Gson gson = new Gson(); // You provide this instance
    Channel channel = ... // Your RabbitMQ channel
    RabbitEventBus<RabbitEvent> rabbitEventBus = new RabbitEventBus<>(gson, channel);
    ```

3.  **Register Event Configuration**
    Configure how your event will be published to RabbitMQ.

    ```java
    RabbitEventConfig<MyRabbitEvent> config = RabbitEventConfigImpl.<MyRabbitEvent>builder()
        .exchangeName("my_exchange")
        .exchangeType(BuiltinExchangeType.TOPIC)
        .properties(new AMQP.BasicProperties.Builder().build())
        .build();
    rabbitEventBus.registerConfig(MyRabbitEvent.class, config);
    ```

4.  **Publish an Event**
    Post the event. It will be sent to RabbitMQ.
    ```java
    rabbitEventBus.post(new MyRabbitEvent());
    ```

5.  **Set up the Listener**
    On a receiving application, set up the `RabbitMQListener` to consume messages and post them to a local `EventBus`.

    ```java
    // Assumes a localEventBus is configured as shown in the core example
    RabbitMQListener listener = new RabbitMQListener(channel, gson, localEventBus);
    listener.startListening("my_queue"); // Start listening on your queue
    ```