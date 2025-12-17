package br.com.sismico.kafka_single_dlt_topic.config;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method as a handler for a specific type of message from the DLQ.
 * The routing is based on a unique field present in the message payload.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface DlqMessageHandler {
    /**
     * A unique field name that identifies this message type.
     * For example, if the presence of the "name" field indicates a FirstMessage,
     * this value should be "name".
     * @return The unique discriminator field name.
     */
    String discriminatorField();
}
