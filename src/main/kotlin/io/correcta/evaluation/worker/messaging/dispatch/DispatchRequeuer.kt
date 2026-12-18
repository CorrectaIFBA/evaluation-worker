package io.correcta.evaluation.worker.messaging.dispatch

import io.correcta.evaluation.worker.config.DispatchProperties
import io.correcta.evaluation.worker.config.EvaluationEventsProperties
import org.springframework.amqp.core.Message
import org.springframework.amqp.core.MessageBuilder
import org.springframework.amqp.core.MessageBuilderSupport
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.stereotype.Component

/*
 * Puts a dispatch message back on its way, as a new message, before the original
 * is acked. Each send waits for the broker's confirm, so a crash between the
 * send and the ack can only duplicate the message, never lose it. A duplicate
 * is harmless: its run gets later sequence numbers, and core-service skips
 * events of a dispatch that already ended.
 */
@Component
class DispatchRequeuer(
    private val rabbitTemplate: RabbitTemplate,
    private val dispatchProperties: DispatchProperties,
    private val eventsProperties: EvaluationEventsProperties,
) {

    /* Sends the dispatch to the retry queue; after worker.dispatch.retry-delay it is back in the dispatch queue as run `attempt`. */
    fun retryLater(original: Message, attempt: Int) {
        val message = copy(original, attempt)
            .setExpiration(dispatchProperties.retryDelay.toMillis().toString())
            .build()

        send("", DispatchMessaging.DISPATCH_RUNNER_RETRY_QUEUE, message)
    }

    /* Parks the dispatch in the dispatch queue's dead-letter queue (<queue>.dlq), for a person to look at. */
    fun deadLetter(original: Message, attempt: Int) {
        send(DispatchMessaging.DEAD_LETTER_EXCHANGE, DispatchMessaging.DISPATCH_RUNNER_QUEUE, copy(original, attempt).build())
    }

    private fun copy(original: Message, attempt: Int): MessageBuilderSupport<Message> =
        MessageBuilder.withBody(original.body)
            .copyProperties(original.messageProperties)
            .setHeader(DispatchMessaging.ATTEMPT_HEADER, attempt)

    private fun send(exchange: String, routingKey: String, message: Message) {
        rabbitTemplate.invoke { operations ->
            operations.send(exchange, routingKey, message)
            operations.waitForConfirmsOrDie(eventsProperties.confirmTimeout.toMillis())
        }
    }
}
