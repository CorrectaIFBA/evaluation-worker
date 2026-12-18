package io.correcta.evaluation.worker.messaging.events.models

/*
 * Result of one test case, from the runner's TestCaseExecutionResult.
 * stdout and stderr are decoded as UTF-8.
 *
 * outputMatched compares stdout with the test case's expected output (see
 * EvaluationEventMapper). It is null when the test case has no expected output
 * or did not end normally.
 */
data class TestCaseExecutionResult(
    val exitCode: Int?,
    val stdout: String,
    val stderr: String,
    val executionTimeMs: Long,
    val memoryUsageBytes: Long,
    val terminationReason: TestCaseTerminationReason?,
    val signalNumber: Int?,
    val outputMatched: Boolean?,
)

enum class TestCaseTerminationReason {
    NORMAL,
    TIME_LIMIT_EXCEEDED,
    MEMORY_LIMIT_EXCEEDED,
    OUTPUT_LIMIT_EXCEEDED,
    SIGNAL_TERMINATED,
    INTERNAL_ERROR,
}
