package io.correcta.evaluation.worker.messaging.dispatch

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.rabbitmq.client.Channel
import io.correcta.evaluation.worker.config.DispatchProperties
import io.correcta.evaluation.worker.messaging.dispatch.models.DispatchWorkerRequest
import io.correcta.evaluation.worker.messaging.events.SequenceNumbers
import io.correcta.evaluation.worker.service.DispatchOutcome
import io.correcta.evaluation.worker.service.EvaluationDispatchService
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.amqp.core.Message
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.stereotype.Component

/*
 * Consumes dispatches published by core-service's outbox. The outbox delivers at
 * least once, and this listener may run a dispatch again, so handling is
 * idempotent on dispatcherId (see SequenceNumbers).
 *
 * Acks are manual (DispatchListenerConfig), and a message is acked only after
 * its run ended and the terminal event was confirmed, or after it was handed on
 * (retry queue, dead-letter queue). Each consumer thread holds one dispatch for
 * the whole run, so spring.rabbitmq.listener.simple.max-concurrency is the most
 * executions one worker drives at once.
 *
 *   outcome                            action
 *   Done                               ack
 *   NoRunner                           retry queue, same run number, ack
 *   Lost, runs left                    retry queue, next run number, ack
 *   Lost, no runs left                 EXECUTION_FAILED + dead-letter queue, ack
 *   redelivered by the broker          counted as a lost run (its worker died), then as above
 *   body is not a dispatch             reject (dead-letter queue)
 *   anything else throws               nack with requeue (comes back redelivered)
 */
@Component
class DispatchWorkerListener(
    val evaluationDispatchService: EvaluationDispatchService,
    val requeuer: DispatchRequeuer,
    val dispatchProperties: DispatchProperties,
    val objectMapper: ObjectMapper,
) {

    private val log: Logger = LoggerFactory.getLogger(DispatchWorkerListener::class.java)

    @RabbitListener(queues = [DispatchMessaging.DISPATCH_RUNNER_QUEUE], containerFactory = DispatchListenerConfig.CONTAINER_FACTORY)
    fun onDispatch(message: Message, channel: Channel) {
        val tag = message.messageProperties.deliveryTag

        val request = try {
            objectMapper.readValue<DispatchWorkerRequest>(message.body)
        } catch (exception: Exception) {
            log.error("Rejecting message {}: not a dispatch.", message.messageProperties.messageId, exception)
            channel.basicReject(tag, false)

            return
        }

        val attempt = attemptOf(message)

        log.info(
            "'{}' - Dispatch received for {} ({} test case(s), run {}, message {}).",
            request.dispatchingType,
            request.dispatcherId,
            request.testCases.size,
            attempt,
            message.messageProperties.messageId,
        )

        try {
            if (message.messageProperties.isRedelivered) {
                // The worker that had it died (or nacked it) mid-run: that run is lost.
                lost(message, request, attempt, SequenceNumbers.first(attempt + 1) - 1, "the worker running it stopped")
            } else {
                handle(message, request, attempt, evaluationDispatchService.dispatch(request, attempt))
            }

            channel.basicAck(tag, false)
        } catch (exception: Exception) {
            log.error("Could not finish dispatch {}; requeueing it.", request.dispatcherId, exception)
            channel.basicNack(tag, false, true)
        }
    }

    private fun handle(message: Message, request: DispatchWorkerRequest, attempt: Int, outcome: DispatchOutcome) {
        when (outcome) {
            DispatchOutcome.Done -> Unit

            DispatchOutcome.NoRunner -> {
                log.warn("No runner took {}; retrying in {}.", request.dispatcherId, dispatchProperties.retryDelay)
                requeuer.retryLater(message, attempt)
            }

            is DispatchOutcome.Lost -> lost(message, request, attempt, outcome.lastSequenceNumber, outcome.reason)
        }
    }

    /*
     * Run `attempt` was lost. Retries as the next run while runs are left; otherwise
     * ends the dispatch with EXECUTION_FAILED and parks the message in the DLQ.
     * lastSequenceNumber is the last number this run may have published.
     */
    private fun lost(message: Message, request: DispatchWorkerRequest, attempt: Int, lastSequenceNumber: Long, reason: String) {
        if (attempt < dispatchProperties.maxAttempts) {
            log.warn("Run {} of {} lost ({}); retrying as run {}.", attempt, request.dispatcherId, reason, attempt + 1)
            requeuer.retryLater(message, attempt + 1)

            return
        }

        log.error("Run {} of {} lost ({}); no runs left, failing it.", attempt, request.dispatcherId, reason)
        evaluationDispatchService.fail(
            request,
            lastSequenceNumber + 1,
            "The evaluation could not be completed after $attempt attempts: $reason.",
        )
        requeuer.deadLetter(message, attempt)
    }

    private fun attemptOf(message: Message): Int =
        (message.messageProperties.headers[DispatchMessaging.ATTEMPT_HEADER] as? Number)?.toInt()?.coerceAtLeast(1) ?: 1
}
