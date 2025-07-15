package gg.mylittleplanet.event.impl.rabbitmq.annotation;

import org.jetbrains.annotations.NotNull;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation for specifying the routing key of a RabbitMQ message.
 * This annotation should only be if custom routing key logic is needed.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface RoutingKey {
    @NotNull String value();
}