package gg.mylittleplanet.event.impl.rabbitmq;

import org.jetbrains.annotations.NotNull;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Retention(RetentionPolicy.RUNTIME) // Makes the annotation available at runtime for inspection
@Target(ElementType.TYPE)           // Allows the annotation to be placed on classes
public @interface RoutingKey {
    @NotNull String value();
}