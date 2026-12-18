package io.correcta.evaluation.worker.messaging.events

import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent

/* Publishes the progress and result of a dispatch for the services that consume them. */
interface EvaluationEventPublisher {

    fun publish(event: EvaluationEvent)
}
