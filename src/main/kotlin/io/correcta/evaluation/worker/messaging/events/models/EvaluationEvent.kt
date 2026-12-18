package io.correcta.evaluation.worker.messaging.events.models

import com.fasterxml.jackson.annotation.JsonSubTypes
import com.fasterxml.jackson.annotation.JsonTypeInfo
import io.correcta.evaluation.worker.messaging.dispatch.models.EvaluationType
import java.time.Instant

/*
 * Events published to RabbitMQ for one dispatch. They mirror the runner's
 * ExecutionEvent stream (runner.proto), one subtype per payload.
 *
 * Wire format: JSON with a "type" field naming the subtype. evaluation-orchestrator
 * keeps a copy of these models (messaging/events/models); keep both identical.
 *
 * sequenceNumber comes from the runner and starts at 1. Events the worker makes
 * itself (a lost stream) continue the sequence of the last event received.
 * When the worker runs a dispatch again (run n > 1), it adds (n - 1) * 1,000,000
 * to every number, so a later run always counts above an earlier one (SequenceNumbers).
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes(
    JsonSubTypes.Type(value = EvaluationEvent.ExecutionStarted::class, name = "EXECUTION_STARTED"),
    JsonSubTypes.Type(value = EvaluationEvent.CompilationStarted::class, name = "COMPILATION_STARTED"),
    JsonSubTypes.Type(value = EvaluationEvent.CompilationCompleted::class, name = "COMPILATION_COMPLETED"),
    JsonSubTypes.Type(value = EvaluationEvent.TestCaseStarted::class, name = "TEST_CASE_STARTED"),
    JsonSubTypes.Type(value = EvaluationEvent.TestCaseCompleted::class, name = "TEST_CASE_COMPLETED"),
    JsonSubTypes.Type(value = EvaluationEvent.ExecutionCompleted::class, name = "EXECUTION_COMPLETED"),
    JsonSubTypes.Type(value = EvaluationEvent.ExecutionFailed::class, name = "EXECUTION_FAILED"),
    JsonSubTypes.Type(value = EvaluationEvent.ExecutionCancelled::class, name = "EXECUTION_CANCELLED"),
)
sealed class EvaluationEvent {
    abstract val dispatcherId: String
    abstract val dispatchingType: EvaluationType
    abstract val sequenceNumber: Long
    abstract val occurredAt: Instant

    data class ExecutionStarted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
    ) : EvaluationEvent()

    data class CompilationStarted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
    ) : EvaluationEvent()

    /* A failed compilation is followed by ExecutionCompleted, with no test case events. */
    data class CompilationCompleted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
        val success: Boolean,
        val compilerOutput: String?,
    ) : EvaluationEvent()

    data class TestCaseStarted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
        val testcaseId: String,
    ) : EvaluationEvent()

    data class TestCaseCompleted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
        val testcaseId: String,
        val result: TestCaseExecutionResult,
    ) : EvaluationEvent()

    data class ExecutionCompleted(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
    ) : EvaluationEvent()

    data class ExecutionFailed(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
        val errorMessage: String,
    ) : EvaluationEvent()

    data class ExecutionCancelled(
        override val dispatcherId: String,
        override val dispatchingType: EvaluationType,
        override val sequenceNumber: Long,
        override val occurredAt: Instant,
    ) : EvaluationEvent()
}
