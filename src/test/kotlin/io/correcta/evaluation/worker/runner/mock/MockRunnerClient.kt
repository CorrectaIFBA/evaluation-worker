package io.correcta.evaluation.worker.runner.mock

import com.google.protobuf.ByteString
import com.google.protobuf.Timestamp
import correcta.runner.v1.RunnerOuterClass
import correcta.runner.v1.RunnerOuterClass.CancelExecutionResponse
import correcta.runner.v1.RunnerOuterClass.CancellationStatus
import correcta.runner.v1.RunnerOuterClass.ExecuteRequest
import correcta.runner.v1.RunnerOuterClass.ExecutionEvent
import correcta.runner.v1.RunnerOuterClass.ExecutionStatus
import correcta.runner.v1.RunnerOuterClass.ExecutionStatusResponse
import io.correcta.evaluation.worker.runner.mock.MockRunnerProperties.Outcome
import io.correcta.evaluation.worker.runner.RunnerClient
import io.correcta.evaluation.worker.runner.RunnerTarget
import io.grpc.Status
import io.grpc.stub.StreamObserver
import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/*
 * Test-only fake runner. Plays back the event stream a real runner would send, one
 * event every eventDelay. Follows the runner's rules: one execution id at a time
 * (ALREADY_EXISTS), at most slots at once (RESOURCE_EXHAUSTED), Cancel ends the
 * stream with EXECUTION_CANCELLED.
 *
 * A real runner never sees expected outputs (the worker compares them). The fake
 * gets them in its constructor so that PASS can print them and FAIL can print
 * something else; the worker still computes outputMatched itself, as with a real runner.
 */
class MockRunnerClient(
    private val properties: MockRunnerProperties,
    private val clock: Clock,
    private val expectedOutputs: Map<String, String?>,
) : RunnerClient {

    private val scheduler = Executors.newSingleThreadScheduledExecutor { Thread(it, "mock-runner").apply { isDaemon = true } }

    /* Running executions and their cancel flag. */
    private val active = ConcurrentHashMap<String, AtomicBoolean>()

    override fun execute(target: RunnerTarget, request: ExecuteRequest, events: StreamObserver<ExecutionEvent>) {
        val id = request.executionId
        val cancelled = AtomicBoolean(false)

        synchronized(active) {
            if (active.containsKey(id)) return events.onError(Status.ALREADY_EXISTS.withDescription("execution already exists").asRuntimeException())
            if (active.size >= properties.slots) return events.onError(Status.RESOURCE_EXHAUSTED.withDescription("runner at capacity").asRuntimeException())

            active[id] = cancelled
        }

        val script = script(request, pick(properties.outcome))
        var sequence = 0L

        fun step(index: Int) {
            if (cancelled.get()) {
                events.onNext(event(id, ++sequence) { it.setExecutionCancelled(RunnerOuterClass.ExecutionCancelledPayload.getDefaultInstance()) })
                finish(id, events)

                return
            }

            events.onNext(event(id, ++sequence, script[index]))

            if (index == script.lastIndex) {
                finish(id, events)
            } else {
                scheduler.schedule({ step(index + 1) }, properties.eventDelay.toMillis(), TimeUnit.MILLISECONDS)
            }
        }

        scheduler.execute { step(0) }
    }

    override fun cancel(target: RunnerTarget, executionId: String): CancelExecutionResponse {
        val flag = active[executionId]
        val status = when {
            flag == null -> CancellationStatus.CANCELLATION_STATUS_NOT_FOUND
            flag.getAndSet(true) -> CancellationStatus.CANCELLATION_STATUS_ALREADY_CANCELLING
            else -> CancellationStatus.CANCELLATION_STATUS_CANCEL_REQUESTED
        }

        return CancelExecutionResponse.newBuilder().setStatus(status).build()
    }

    /* The mock keeps nothing after an execution ends: known ids are running, the rest unknown. */
    override fun getExecutionStatus(target: RunnerTarget, executionId: String): ExecutionStatusResponse =
        ExecutionStatusResponse.newBuilder()
            .setExecutionId(executionId)
            .setStatus(if (active.containsKey(executionId)) ExecutionStatus.EXECUTION_STATUS_RUNNING else ExecutionStatus.EXECUTION_STATUS_UNKNOWN)
            .build()

    fun shutdown() {
        scheduler.shutdownNow()
    }

    private fun finish(id: String, events: StreamObserver<ExecutionEvent>) {
        active.remove(id)
        events.onCompleted()
    }

    private fun pick(outcome: Outcome): Outcome =
        if (outcome == Outcome.RANDOM) listOf(Outcome.PASS, Outcome.FAIL, Outcome.COMPILE_ERROR, Outcome.RUNNER_ERROR).random() else outcome

    /* Payload setters, in stream order. */
    private fun script(request: ExecuteRequest, outcome: Outcome): List<(ExecutionEvent.Builder) -> Unit> {
        val steps = mutableListOf<(ExecutionEvent.Builder) -> Unit>(
            { it.setExecutionStarted(RunnerOuterClass.ExecutionStartedPayload.getDefaultInstance()) },
            { it.setCompilationStarted(RunnerOuterClass.CompilationStartedPayload.getDefaultInstance()) },
        )
        val compiled = outcome != Outcome.COMPILE_ERROR

        steps += {
            it.setCompilationCompleted(
                RunnerOuterClass.CompilationCompletedPayload.newBuilder()
                    .setSuccess(compiled)
                    .apply { if (!compiled) compilerOutput = "source.c:1:1: error: mock compilation error" },
            )
        }

        when (outcome) {
            Outcome.COMPILE_ERROR -> Unit
            Outcome.RUNNER_ERROR -> {
                steps += { it.setExecutionFailed(RunnerOuterClass.ExecutionFailedPayload.newBuilder().setErrorMessage("mock runner error")) }

                return steps
            }
            else -> request.testCasesList.forEach { testCase ->
                val expected = expectedOutputs[testCase.testcaseId].orEmpty()
                val stdout = if (outcome == Outcome.PASS) expected else "$expected\nmock wrong answer\n"

                steps += { it.setTestCaseStarted(RunnerOuterClass.TestCaseStartedPayload.newBuilder().setTestcaseId(testCase.testcaseId)) }
                steps += {
                    it.setTestCaseCompleted(
                        RunnerOuterClass.TestCaseCompletedPayload.newBuilder()
                            .setTestcaseId(testCase.testcaseId)
                            .setResult(result(stdout)),
                    )
                }
            }
        }

        steps += { it.setExecutionCompleted(RunnerOuterClass.ExecutionCompletedPayload.getDefaultInstance()) }

        return steps
    }

    private fun result(stdout: String): RunnerOuterClass.TestCaseExecutionResult =
        RunnerOuterClass.TestCaseExecutionResult.newBuilder()
            .setExitCode(0)
            .setStdout(ByteString.copyFromUtf8(stdout))
            .setStderr(ByteString.EMPTY)
            .setExecutionTimeMs(1)
            .setMemoryUsageBytes(1024 * 1024)
            .setTerminationReason(RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_NORMAL)
            .build()

    private fun event(id: String, sequence: Long, payload: (ExecutionEvent.Builder) -> Unit): ExecutionEvent {
        val now = clock.instant()

        return ExecutionEvent.newBuilder()
            .setExecutionId(id)
            .setSequenceNumber(sequence)
            .setOccurredAt(Timestamp.newBuilder().setSeconds(now.epochSecond).setNanos(now.nano))
            .apply(payload)
            .build()
    }
}
