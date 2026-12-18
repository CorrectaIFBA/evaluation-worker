package io.correcta.evaluation.worker.messaging.dispatch

import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.Declarable
import org.springframework.amqp.core.Declarables
import org.springframework.amqp.core.DirectExchange
import org.springframework.amqp.core.QueueBuilder
import org.springframework.amqp.core.TopicExchange
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/*
 * Same topology as core-service's EvaluationMessaging (io.correcta.evaluation.api.messaging). Every service
 * that takes part declares the whole topology (declarations are idempotent), so
 * a message published before the other side ever started is queued, not dropped.
 * Keep both copies identical: a queue declared with other arguments fails with
 * PRECONDITION_FAILED.
 */
object DispatchMessaging {
    const val EXCHANGE = "correcta.evaluations"
    const val DEAD_LETTER_EXCHANGE = "correcta.evaluations.dlx"

    const val TRIGGER_EVALUATION_KEY = "evaluation.trigger"
    const val DISPATCH_RUNNER_KEY = "evaluation.dispatch-runner"

    const val TRIGGER_EVALUATION_QUEUE = "evaluation-orchestrator.evaluation-trigger"
    const val DISPATCH_RUNNER_QUEUE = "evaluation-runner.evaluation-dispatch-runner"

    /*
     * Events of every dispatch, published by the worker and applied by core-service.
     * One active consumer at a time (x-single-active-consumer), so events are
     * applied in publish order even with several core-service replicas.
     */
    const val EVALUATION_EVENTS_KEY = "evaluation.events"
    const val EVALUATION_EVENTS_QUEUE = "evaluation-orchestrator.evaluation-events"

    /*
     * Dispatches waiting to be tried again (lost run, or every runner busy). Only the
     * worker uses it, so only the worker declares it. Messages reach it through the
     * default exchange (routing key = queue name), carry their own TTL (expiration,
     * worker.dispatch.retry-delay) and, when it ends, are dead-lettered back to
     * EXCHANGE with DISPATCH_RUNNER_KEY, so they land in DISPATCH_RUNNER_QUEUE again.
     * The queue has no x-message-ttl: changing the delay then needs no redeclaration.
     */
    const val DISPATCH_RUNNER_RETRY_QUEUE = "$DISPATCH_RUNNER_QUEUE.retry"

    /* Header with the run number of a dispatch, from 1. Missing means 1. */
    const val ATTEMPT_HEADER = "x-correcta-attempt"
}

@Configuration
class DispatchMessagingConfig {

    @Bean
    fun evaluationMessagingTopology(): Declarables {
        val exchange = TopicExchange(DispatchMessaging.EXCHANGE, true, false)
        val deadLetters = DirectExchange(DispatchMessaging.DEAD_LETTER_EXCHANGE, true, false)
        val declarables = mutableListOf<Declarable>(exchange, deadLetters)

        listOf(
            Triple(DispatchMessaging.TRIGGER_EVALUATION_QUEUE, DispatchMessaging.TRIGGER_EVALUATION_KEY, false),
            Triple(DispatchMessaging.DISPATCH_RUNNER_QUEUE, DispatchMessaging.DISPATCH_RUNNER_KEY, false),
            Triple(DispatchMessaging.EVALUATION_EVENTS_QUEUE, DispatchMessaging.EVALUATION_EVENTS_KEY, true),
        ).forEach { (name, routingKey, singleActiveConsumer) ->
            val queue = QueueBuilder.durable(name)
                .deadLetterExchange(DispatchMessaging.DEAD_LETTER_EXCHANGE)
                .deadLetterRoutingKey(name)
                .apply { if (singleActiveConsumer) singleActiveConsumer() }
                .build()
            val deadLetterQueue = QueueBuilder.durable("$name.dlq").build()

            declarables += queue
            declarables += deadLetterQueue
            declarables += BindingBuilder.bind(queue).to(exchange).with(routingKey)
            declarables += BindingBuilder.bind(deadLetterQueue).to(deadLetters).with(name)
        }

        declarables += QueueBuilder.durable(DispatchMessaging.DISPATCH_RUNNER_RETRY_QUEUE)
            .deadLetterExchange(DispatchMessaging.EXCHANGE)
            .deadLetterRoutingKey(DispatchMessaging.DISPATCH_RUNNER_KEY)
            .build()

        return Declarables(declarables)
    }
}
