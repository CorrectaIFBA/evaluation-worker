package io.correcta.evaluation.worker.messaging.events

import correcta.runner.v1.RunnerOuterClass
import correcta.runner.v1.RunnerOuterClass.ExecutionEvent.PayloadCase
import io.correcta.evaluation.worker.messaging.dispatch.models.DispatchWorkerRequest
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.messaging.events.models.TestCaseExecutionResult
import io.correcta.evaluation.worker.messaging.events.models.TestCaseTerminationReason
import java.time.Instant

/* Maps the runner's ExecutionEvent (gRPC) to the EvaluationEvent published to RabbitMQ. */
object EvaluationEventMapper {

    /*
     * Returns null for an event without payload; there is nothing to publish for it.
     * sequenceOffset moves the runner's number into the block of the current run (SequenceNumbers).
     */
    fun map(request: DispatchWorkerRequest, event: RunnerOuterClass.ExecutionEvent, sequenceOffset: Long = 0): EvaluationEvent? {
        val dispatcherId = request.dispatcherId
        val type = request.dispatchingType
        val sequence = sequenceOffset + event.sequenceNumber
        val occurredAt = Instant.ofEpochSecond(event.occurredAt.seconds, event.occurredAt.nanos.toLong())

        return when (event.payloadCase) {
            PayloadCase.EXECUTION_STARTED ->
                EvaluationEvent.ExecutionStarted(dispatcherId, type, sequence, occurredAt)

            PayloadCase.COMPILATION_STARTED ->
                EvaluationEvent.CompilationStarted(dispatcherId, type, sequence, occurredAt)

            PayloadCase.COMPILATION_COMPLETED -> {
                val payload = event.compilationCompleted
                EvaluationEvent.CompilationCompleted(
                    dispatcherId, type, sequence, occurredAt,
                    success = payload.success,
                    compilerOutput = if (payload.hasCompilerOutput()) payload.compilerOutput else null,
                )
            }

            PayloadCase.TEST_CASE_STARTED ->
                EvaluationEvent.TestCaseStarted(dispatcherId, type, sequence, occurredAt, event.testCaseStarted.testcaseId)

            PayloadCase.TEST_CASE_COMPLETED -> {
                val payload = event.testCaseCompleted
                val expectedOutput = request.testCases.firstOrNull { it.id == payload.testcaseId }?.expectedOutput
                EvaluationEvent.TestCaseCompleted(
                    dispatcherId, type, sequence, occurredAt,
                    testcaseId = payload.testcaseId,
                    result = mapResult(payload.result, expectedOutput),
                )
            }

            PayloadCase.EXECUTION_COMPLETED ->
                EvaluationEvent.ExecutionCompleted(dispatcherId, type, sequence, occurredAt)

            PayloadCase.EXECUTION_FAILED ->
                EvaluationEvent.ExecutionFailed(dispatcherId, type, sequence, occurredAt, event.executionFailed.errorMessage)

            PayloadCase.EXECUTION_CANCELLED ->
                EvaluationEvent.ExecutionCancelled(dispatcherId, type, sequence, occurredAt)

            PayloadCase.PAYLOAD_NOT_SET, null -> null
        }
    }

    private fun mapResult(result: RunnerOuterClass.TestCaseExecutionResult, expectedOutput: String?): TestCaseExecutionResult {
        val stdout = result.stdout.toStringUtf8()
        val terminationReason = if (result.hasTerminationReason()) mapTerminationReason(result.terminationReason) else null
        val exitCode = if (result.hasExitCode()) result.exitCode else null
        val endedNormally = terminationReason == TestCaseTerminationReason.NORMAL && exitCode == 0

        return TestCaseExecutionResult(
            exitCode = exitCode,
            stdout = stdout,
            stderr = result.stderr.toStringUtf8(),
            executionTimeMs = result.executionTimeMs,
            memoryUsageBytes = result.memoryUsageBytes,
            terminationReason = terminationReason,
            signalNumber = if (result.hasSignalNumber()) result.signalNumber else null,
            outputMatched = if (endedNormally && expectedOutput != null) outputMatches(stdout, expectedOutput) else null,
        )
    }

    private fun mapTerminationReason(reason: RunnerOuterClass.TestCaseTerminationReason): TestCaseTerminationReason? =
        when (reason) {
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_NORMAL -> TestCaseTerminationReason.NORMAL
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_TIME_LIMIT_EXCEEDED -> TestCaseTerminationReason.TIME_LIMIT_EXCEEDED
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_MEMORY_LIMIT_EXCEEDED -> TestCaseTerminationReason.MEMORY_LIMIT_EXCEEDED
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_OUTPUT_LIMIT_EXCEEDED -> TestCaseTerminationReason.OUTPUT_LIMIT_EXCEEDED
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_SIGNAL_TERMINATED -> TestCaseTerminationReason.SIGNAL_TERMINATED
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_INTERNAL_ERROR -> TestCaseTerminationReason.INTERNAL_ERROR
            RunnerOuterClass.TestCaseTerminationReason.TEST_CASE_TERMINATION_REASON_UNSPECIFIED,
            RunnerOuterClass.TestCaseTerminationReason.UNRECOGNIZED -> null
        }

    /* Line endings and trailing whitespace on each line, and trailing blank lines, do not count. */
    fun outputMatches(actual: String, expected: String): Boolean = normalize(actual) == normalize(expected)

    private fun normalize(output: String): String =
        output.replace("\r\n", "\n")
            .lines()
            .map { it.trimEnd() }
            .dropLastWhile { it.isEmpty() }
            .joinToString("\n")
}
