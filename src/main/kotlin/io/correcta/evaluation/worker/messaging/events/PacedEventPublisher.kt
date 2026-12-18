package io.correcta.evaluation.worker.messaging.events

import io.correcta.evaluation.worker.config.EvaluationEventsProperties
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import jakarta.annotation.PreDestroy
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component

/*
 * Spaces the events of one dispatch at least worker.events.publish-delay apart,
 * so a student watching the run sees each step. The runner's stream is read at
 * full speed (its deadline keeps running); only publishing waits.
 *
 * One scheduler thread publishes everything, so events leave in the order they
 * were scheduled. Publishing is one broker confirm per event, so one thread is enough.
 */
@Component
class PacedEventPublisher(
    val eventPublisher: EvaluationEventPublisher,
    val properties: EvaluationEventsProperties,
) {

    private val scheduler = Executors.newSingleThreadScheduledExecutor { Thread(it, "event-pacer").apply { isDaemon = true } }

    /* Earliest time (nanoTime) the next event of each dispatch may leave. */
    private val nextSlot = ConcurrentHashMap<String, Long>()

    /*
     * Schedules the event. The future completes once the broker confirmed it, or
     * completes exceptionally when publishing failed (the failure is also logged).
     * Callers that must not lose the event (the terminal one) wait on it.
     */
    fun publish(event: EvaluationEvent, last: Boolean = false): CompletableFuture<Unit> {
        val published = CompletableFuture<Unit>()
        val delay = properties.publishDelay.toNanos()
        val now = System.nanoTime()
        var at = now

        nextSlot.compute(event.dispatcherId) { _, slot ->
            at = maxOf(now, slot ?: now)
            at + delay
        }

        scheduler.schedule({
            try {
                eventPublisher.publish(event)
                published.complete(Unit)
            } catch (exception: Exception) {
                log.error("Failed to publish {} #{} of {}.", event::class.simpleName, event.sequenceNumber, event.dispatcherId, exception)
                published.completeExceptionally(exception)
            } finally {
                if (last) nextSlot.remove(event.dispatcherId)
            }
        }, at - now, TimeUnit.NANOSECONDS)

        return published
    }

    @PreDestroy
    fun shutdown() {
        // Publish what is already scheduled before the producer closes.
        scheduler.shutdown()
        scheduler.awaitTermination(30, TimeUnit.SECONDS)
    }

    companion object {
        private val log = LoggerFactory.getLogger(PacedEventPublisher::class.java)
    }
}
