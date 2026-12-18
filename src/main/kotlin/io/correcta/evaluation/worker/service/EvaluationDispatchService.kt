package io.correcta.evaluation.worker.service

import correcta.runner.v1.RunnerOuterClass
import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.messaging.dispatch.models.DispatchWorkerRequest
import io.correcta.evaluation.worker.messaging.events.EvaluationEventMapper
import io.correcta.evaluation.worker.messaging.events.PacedEventPublisher
import io.correcta.evaluation.worker.messaging.events.SequenceNumbers
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.runner.RunnerClient
import io.correcta.evaluation.worker.runner.RunnerSelector
import io.correcta.evaluation.worker.runner.RunnerTarget
import io.grpc.Status
import io.grpc.stub.StreamObserver
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service

/*
 * Runs one delivery of a dispatch: picks a runner, streams the execution and
 * republishes the runner's events to RabbitMQ. Also cancels the dispatches it runs.
 *
 * dispatch() blocks the calling listener thread until the run ends and its terminal
 * event is confirmed by the broker, so the dispatch message is acked only then
 * (DispatchWorkerListener). A worker that dies mid-run leaves the message unacked,
 * and the broker hands it to another worker.
 */
@Service
class EvaluationDispatchService(
    val runnerSelector: RunnerSelector,
    val runnerClient: RunnerClient,
    val eventPublisher: PacedEventPublisher,
    val runnerProperties: RunnerProperties,
    val clock: Clock,
) {

    /* Dispatches streaming on this instance: the runner and execution id of each. Cancel must reach that runner. */
    private val running = ConcurrentHashMap<String, Running>()

    /* Cancels that arrived before their dispatch, with when they arrived. */
    private val cancelledEarly = ConcurrentHashMap<String, Instant>()

    /*
     * attempt is the run number (1 for the first delivery), from the message's
     * x-correcta-attempt header. It moves the published sequence numbers into
     * this run's block (SequenceNumbers) and makes the runner's execution id unique per run.
     */
    fun dispatch(request: DispatchWorkerRequest, attempt: Int): DispatchOutcome {
        if (takeEarlyCancel(request, attempt)) return DispatchOutcome.Done

        val executionRequest = executeRequest(request, attempt)

        for (target in runnerSelector.candidates()) {
            if (!runnerSelector.tryAcquire(target)) continue

            val result = try {
                if (takeEarlyCancel(request, attempt)) return DispatchOutcome.Done

                log.info("Dispatching {} (run {}) to runner {}.", request.dispatcherId, attempt, target.name)

                run(target, request, executionRequest, attempt)
            } finally {
                runnerSelector.release(target)
            }

            when (result) {
                is RunResult.Refused -> {
                    log.info("Runner {} refused {}: {}.", target.name, request.dispatcherId, result.code)

                    if (result.code == Status.Code.UNAVAILABLE) runnerSelector.markUnavailable(target)
                }

                is RunResult.Ended -> {
                    // Throws when the terminal event could not be published: the listener requeues the dispatch.
                    result.terminalPublished.join()

                    return DispatchOutcome.Done
                }

                is RunResult.Lost -> return DispatchOutcome.Lost(result.reason, result.lastSequenceNumber)

                RunResult.Duplicate -> {
                    log.warn("Runner {} already runs {} as run {}; dropping this copy.", target.name, request.dispatcherId, attempt)

                    return DispatchOutcome.Done
                }
            }
        }

        return DispatchOutcome.NoRunner
    }

    /* Publishes EXECUTION_FAILED as the last event of the dispatch and waits for the broker's confirm. */
    fun fail(request: DispatchWorkerRequest, sequenceNumber: Long, errorMessage: String) {
        eventPublisher.publish(
            EvaluationEvent.ExecutionFailed(request.dispatcherId, request.dispatchingType, sequenceNumber, clock.instant(), errorMessage),
            last = true,
        ).join()
    }

    /*
     * Every worker instance gets every cancel. The one running the dispatch asks
     * its runner to stop; the runner then ends the stream with ExecutionCancelled.
     * The others remember it briefly, in case the dispatch reaches them later
     * (it may also be waiting in the retry queue).
     */
    fun cancel(dispatcherId: String) {
        val current = running[dispatcherId]

        if (current == null) {
            val now = clock.instant()
            cancelledEarly.entries.removeIf { it.value.isBefore(now.minus(CANCEL_MEMORY)) }
            cancelledEarly[dispatcherId] = now

            return
        }

        val response = try {
            runnerClient.cancel(current.target, current.executionId)
        } catch (exception: Exception) {
            log.error("Failed to cancel execution {} on runner {}.", current.executionId, current.target.name, exception)

            return
        }

        log.info("Cancel of execution {} on runner {}: {}.", current.executionId, current.target.name, response.status)
    }

    private fun takeEarlyCancel(request: DispatchWorkerRequest, attempt: Int): Boolean {
        if (cancelledEarly.remove(request.dispatcherId) == null) return false

        log.info("Skipping dispatch {}: cancelled before it started.", request.dispatcherId)

        eventPublisher.publish(
            EvaluationEvent.ExecutionCancelled(request.dispatcherId, request.dispatchingType, SequenceNumbers.first(attempt), clock.instant()),
            last = true,
        ).join()

        return true
    }

    /* Streams one execution on one runner and waits for it to end. */
    private fun run(
        target: RunnerTarget,
        request: DispatchWorkerRequest,
        executionRequest: RunnerOuterClass.ExecuteRequest,
        attempt: Int,
    ): RunResult {
        val observer = RunObserver(request, SequenceNumbers.offset(attempt))

        running[request.dispatcherId] = Running(target, executionRequest.executionId)

        try {
            try {
                runnerClient.execute(target, executionRequest, observer)
            } catch (exception: Exception) {
                // Nothing reached the runner (for example a channel that could not be built): try the next one.
                log.warn("Could not call runner {}.", target.name, exception)

                return RunResult.Refused(Status.Code.UNAVAILABLE)
            }

            // The gRPC deadline ends the stream first; this only guards against a client that never calls back.
            return observer.result.get(runnerProperties.executeDeadline.plus(RESULT_GRACE).toMillis(), TimeUnit.MILLISECONDS)
        } catch (exception: TimeoutException) {
            return RunResult.Lost("no answer from runner ${target.name}", observer.lastSequenceNumber.get())
        } finally {
            running.remove(request.dispatcherId)
        }
    }

    /*
     * Republishes the runner's events and turns the end of the stream into a RunResult.
     *
     *   terminal event seen                     -> Ended (wait for its publish)
     *   error before any event, RESOURCE_EXHAUSTED or UNAVAILABLE
     *                                           -> Refused (nothing ran; try the next runner)
     *   error before any event, ALREADY_EXISTS  -> Duplicate (another copy of this message runs this run)
     *   error after events, transport loss      -> Lost (retry the dispatch)
     *   any other error, or end without terminal event
     *                                           -> Ended, after publishing EXECUTION_FAILED
     */
    private inner class RunObserver(
        private val request: DispatchWorkerRequest,
        private val sequenceOffset: Long,
    ) : StreamObserver<RunnerOuterClass.ExecutionEvent> {

        val result = CompletableFuture<RunResult>()
        val lastSequenceNumber = AtomicLong(sequenceOffset)
        private val terminal = AtomicReference<CompletableFuture<Unit>?>(null)

        override fun onNext(event: RunnerOuterClass.ExecutionEvent) {
            log.debug("Received execution event for {}: {}", request.dispatcherId, event.payloadCase)

            val evaluationEvent = EvaluationEventMapper.map(request, event, sequenceOffset) ?: return
            val isTerminal = evaluationEvent.isTerminal()

            lastSequenceNumber.updateAndGet { maxOf(it, evaluationEvent.sequenceNumber) }

            val published = eventPublisher.publish(evaluationEvent, last = isTerminal)

            if (isTerminal) terminal.compareAndSet(null, published)
        }

        override fun onError(t: Throwable) {
            val status = Status.fromThrowable(t)
            val terminalPublished = terminal.get()
            val nothingReceived = lastSequenceNumber.get() == sequenceOffset

            result.complete(
                when {
                    terminalPublished != null -> RunResult.Ended(terminalPublished)

                    nothingReceived && status.code in REFUSED -> RunResult.Refused(status.code)

                    nothingReceived && status.code == Status.Code.ALREADY_EXISTS -> RunResult.Duplicate

                    status.code in LOST -> {
                        log.warn("Lost the runner's stream of {}: {}.", request.dispatcherId, status)
                        RunResult.Lost("${status.code}: ${status.description}", lastSequenceNumber.get())
                    }

                    else -> {
                        log.error("Execution of {} failed on the runner: {}.", request.dispatcherId, status)
                        failed("Runner error ${status.code}: ${status.description ?: t.message}")
                    }
                },
            )
        }

        override fun onCompleted() {
            val terminalPublished = terminal.get()

            if (terminalPublished != null) {
                result.complete(RunResult.Ended(terminalPublished))
            } else {
                log.warn("Runner stream of {} ended without a terminal event.", request.dispatcherId)
                result.complete(failed("The runner ended the execution without a result."))
            }
        }

        private fun failed(errorMessage: String): RunResult.Ended =
            RunResult.Ended(
                eventPublisher.publish(
                    EvaluationEvent.ExecutionFailed(
                        dispatcherId = request.dispatcherId,
                        dispatchingType = request.dispatchingType,
                        sequenceNumber = lastSequenceNumber.incrementAndGet(),
                        occurredAt = clock.instant(),
                        errorMessage = errorMessage,
                    ),
                    last = true,
                ),
            )
    }

    private fun executeRequest(request: DispatchWorkerRequest, attempt: Int): RunnerOuterClass.ExecuteRequest {
        val compilationLimits = RunnerOuterClass.CompilationLimits.newBuilder()
            .setTimeLimitMs(runnerProperties.limits.compilationTime.toMillis())
            .setMemoryLimitBytes(runnerProperties.limits.compilationMemoryBytes)
            .build()

        val testCases = request.testCases.map { testcase ->
            RunnerOuterClass.TestCase.newBuilder()
                .setTestcaseId(testcase.id)
                .setInput(testcase.input.orEmpty())
                .setMemoryLimitBytes(testcase.memoryLimitMB * 1024L * 1024L)
                .setTimeLimitMs(testcase.timeLimitSeconds * 1000L)
                .build()
        }

        return RunnerOuterClass.ExecuteRequest.newBuilder()
            // The runner remembers every execution id it has seen; a second run on the same runner needs a new one.
            .setExecutionId(executionId(request.dispatcherId, attempt))
            .setSourceCode(request.sourceCode)
            .setLanguage(request.language)
            .setHarness(request.harness)
            .setCompilationLimits(compilationLimits)
            .setMaxOutputBytes(runnerProperties.limits.maxOutputBytes)
            .setMaxParallelTestCases(runnerProperties.limits.maxParallelTestCases)
            .addAllTestCases(testCases)
            .build()
    }

    private fun EvaluationEvent.isTerminal(): Boolean =
        this is EvaluationEvent.ExecutionCompleted ||
            this is EvaluationEvent.ExecutionFailed ||
            this is EvaluationEvent.ExecutionCancelled

    private data class Running(val target: RunnerTarget, val executionId: String)

    private sealed interface RunResult {
        data class Refused(val code: Status.Code) : RunResult
        data class Ended(val terminalPublished: CompletableFuture<Unit>) : RunResult
        data class Lost(val reason: String, val lastSequenceNumber: Long) : RunResult

        /* The runner already has this execution id: a duplicate message of the same run is running there. */
        data object Duplicate : RunResult
    }

    companion object {
        private val log = LoggerFactory.getLogger(EvaluationDispatchService::class.java)
        private val CANCEL_MEMORY: Duration = Duration.ofMinutes(15)
        private val RESULT_GRACE: Duration = Duration.ofSeconds(30)

        /* Before any event: the runner did not start the execution, another runner may. */
        private val REFUSED = setOf(Status.Code.RESOURCE_EXHAUSTED, Status.Code.UNAVAILABLE)

        /* After events: the transport broke, not the execution. The runner aborts it when its client goes away. */
        private val LOST = setOf(Status.Code.UNAVAILABLE, Status.Code.CANCELLED, Status.Code.UNKNOWN, Status.Code.ABORTED)

        fun executionId(dispatcherId: String, attempt: Int): String = "$dispatcherId:$attempt"
    }
}
