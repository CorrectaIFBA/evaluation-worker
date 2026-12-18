package io.correcta.evaluation.worker.support

import correcta.runner.v1.RunnerOuterClass
import correcta.runner.v1.RunnerOuterClass.CancelExecutionResponse
import correcta.runner.v1.RunnerOuterClass.ExecuteRequest
import correcta.runner.v1.RunnerOuterClass.ExecutionEvent
import correcta.runner.v1.RunnerOuterClass.ExecutionStatusResponse
import io.correcta.evaluation.worker.config.EvaluationEventsProperties
import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.messaging.dispatch.models.DispatchTestcase
import io.correcta.evaluation.worker.messaging.dispatch.models.DispatchWorkerRequest
import io.correcta.evaluation.worker.messaging.dispatch.models.EvaluationType
import io.correcta.evaluation.worker.messaging.dispatch.models.TestcaseType
import io.correcta.evaluation.worker.messaging.events.EvaluationEventPublisher
import io.correcta.evaluation.worker.messaging.events.PacedEventPublisher
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.runner.RunnerClient
import io.correcta.evaluation.worker.runner.RunnerTarget
import io.correcta.evaluation.worker.runner.discovery.RunnerDiscovery
import io.grpc.Status
import io.grpc.stub.StreamObserver
import java.time.Clock
import java.time.Duration
import java.util.Collections

val clock: Clock = Clock.systemUTC()

fun target(name: String, slots: Int = 2) = RunnerTarget(name = name, host = name, port = 50051, slots = slots)

fun request(dispatcherId: String = "d1", testCases: Int = 2) = DispatchWorkerRequest(
    dispatcherId = dispatcherId,
    dispatchingType = EvaluationType.PARTIAL,
    sourceCode = "int main(void) { return 0; }",
    language = "C",
    testCases = (1..testCases).map {
        DispatchTestcase(
            id = "t$it",
            questionId = "q1",
            position = it,
            input = null,
            expectedOutput = "out$it",
            timeLimitSeconds = 1,
            memoryLimitMB = 64,
            type = TestcaseType.PUBLIC,
            createdAt = "",
            updatedAt = "",
        )
    },
)

fun runnerProperties() = RunnerProperties(executeDeadline = Duration.ofSeconds(5), unavailableCooldown = Duration.ofMinutes(1))

class FixedDiscovery(var targets: List<RunnerTarget>) : RunnerDiscovery {
    override fun runners() = targets
}

/* Keeps every published event, in publish order. */
class RecordingEventPublisher : EvaluationEventPublisher {
    val events: MutableList<EvaluationEvent> = Collections.synchronizedList(mutableListOf())

    override fun publish(event: EvaluationEvent) {
        events += event
    }
}

fun pacedPublisher(recording: RecordingEventPublisher) =
    PacedEventPublisher(recording, EvaluationEventsProperties(publishDelay = Duration.ZERO))

/* Answers each Execute with the script registered for the target (by name); records every call. */
class ScriptedRunnerClient : RunnerClient {
    val scripts = mutableMapOf<String, (ExecuteRequest, StreamObserver<ExecutionEvent>) -> Unit>()
    val calls: MutableList<Pair<String, String>> = Collections.synchronizedList(mutableListOf())
    val cancels: MutableList<Pair<String, String>> = Collections.synchronizedList(mutableListOf())

    override fun execute(target: RunnerTarget, request: ExecuteRequest, events: StreamObserver<ExecutionEvent>) {
        calls += target.name to request.executionId
        (scripts[target.name] ?: error("No script for ${target.name}"))(request, events)
    }

    override fun cancel(target: RunnerTarget, executionId: String): CancelExecutionResponse {
        cancels += target.name to executionId

        return CancelExecutionResponse.newBuilder()
            .setStatus(RunnerOuterClass.CancellationStatus.CANCELLATION_STATUS_CANCEL_REQUESTED)
            .build()
    }

    override fun getExecutionStatus(target: RunnerTarget, executionId: String): ExecutionStatusResponse =
        ExecutionStatusResponse.getDefaultInstance()
}

/* Scripts: what a runner sends. */
object Runner {

    fun completes(request: ExecuteRequest, events: StreamObserver<ExecutionEvent>) {
        var sequence = 0L
        events.onNext(event(++sequence) { it.setExecutionStarted(RunnerOuterClass.ExecutionStartedPayload.getDefaultInstance()) })
        request.testCasesList.forEach { testCase ->
            events.onNext(event(++sequence) { it.setTestCaseStarted(RunnerOuterClass.TestCaseStartedPayload.newBuilder().setTestcaseId(testCase.testcaseId)) })
        }
        events.onNext(event(++sequence) { it.setExecutionCompleted(RunnerOuterClass.ExecutionCompletedPayload.getDefaultInstance()) })
        events.onCompleted()
    }

    fun refuses(code: Status.Code) = { _: ExecuteRequest, events: StreamObserver<ExecutionEvent> ->
        events.onError(code.toStatus().withDescription("refused").asRuntimeException())
    }

    /* Sends `before` events, then fails with `code`. */
    fun breaksAfter(before: Int, code: Status.Code) = { _: ExecuteRequest, events: StreamObserver<ExecutionEvent> ->
        (1..before).forEach { sequence ->
            events.onNext(event(sequence.toLong()) { it.setCompilationStarted(RunnerOuterClass.CompilationStartedPayload.getDefaultInstance()) })
        }
        events.onError(code.toStatus().withDescription("broke").asRuntimeException())
    }

    fun endsWithoutResult(request: ExecuteRequest, events: StreamObserver<ExecutionEvent>) {
        events.onNext(event(1) { it.setExecutionStarted(RunnerOuterClass.ExecutionStartedPayload.getDefaultInstance()) })
        events.onCompleted()
    }

    fun event(sequence: Long, payload: (ExecutionEvent.Builder) -> Unit): ExecutionEvent =
        ExecutionEvent.newBuilder().setSequenceNumber(sequence).apply(payload).build()
}
