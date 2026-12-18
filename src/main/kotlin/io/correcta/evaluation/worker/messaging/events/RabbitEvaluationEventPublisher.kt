package io.correcta.evaluation.worker.messaging.events

import com.fasterxml.jackson.databind.ObjectMapper
import io.correcta.evaluation.worker.config.EvaluationEventsProperties
import io.correcta.evaluation.worker.messaging.dispatch.DispatchMessaging
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import org.springframework.amqp.core.Message
import org.springframework.amqp.core.MessageBuilder
import org.springframework.amqp.core.MessageDeliveryMode
import org.springframework.amqp.core.MessageProperties
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.stereotype.Component

/*
 * Publishes every event to one queue with a single active consumer, so the
 * events of one dispatch are applied in the order they leave here.
 * Each publish waits for the broker's confirm; a failure throws to the caller.
 *
 * The body is JSON written by the application ObjectMapper (subtype name in
 * "type", ISO-8601 timestamps), with no Java type headers.
 */
@Component
class RabbitEvaluationEventPublisher(
    val rabbitTemplate: RabbitTemplate,
    val objectMapper: ObjectMapper,
    val properties: EvaluationEventsProperties,
) : EvaluationEventPublisher {

    override fun publish(event: EvaluationEvent) {
        val message = toMessage(event)

        rabbitTemplate.invoke { operations ->
            operations.send(DispatchMessaging.EXCHANGE, DispatchMessaging.EVALUATION_EVENTS_KEY, message)
            operations.waitForConfirmsOrDie(properties.confirmTimeout.toMillis())
        }
    }

    fun toMessage(event: EvaluationEvent): Message =
        MessageBuilder.withBody(objectMapper.writeValueAsBytes(event))
            .setContentType(MessageProperties.CONTENT_TYPE_JSON)
            .setContentEncoding("UTF-8")
            .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
            .setMessageId("${event.dispatcherId}:${event.sequenceNumber}")
            .setCorrelationId(event.dispatcherId)
            .build()
}
