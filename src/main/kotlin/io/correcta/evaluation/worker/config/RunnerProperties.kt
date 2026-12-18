package io.correcta.evaluation.worker.config

import io.correcta.evaluation.worker.runner.RunnerMode
import java.time.Duration
import org.springframework.boot.context.properties.ConfigurationProperties

/*
 * gRPC client of evaluation-testcase-runner, and the limits the worker sends in
 * every ExecuteRequest. The runner rejects limits above its own caps (RUNNER_MAX_*),
 * so keep these at or below them.
 */
@ConfigurationProperties("worker.runner")
data class RunnerProperties(
    /* Where runners come from. See RunnerMode. */
    val mode: RunnerMode = RunnerMode.KUBERNETES,
    /* gRPC port used when a runner does not say which port it serves on (pod without the named port). */
    val port: Int = 50051,
    /*
     * Executions the worker sends at once to one runner, when the runner does not say
     * (pod annotation, static target suffix). Match RUNNER_MAX_EXECUTIONS.
     */
    val defaultSlots: Int = 4,
    /* How long a runner that answered UNAVAILABLE is left out of the selection. */
    val unavailableCooldown: Duration = Duration.ofSeconds(10),
    /* Deadline of the Execute stream, from the call to the last event. */
    val executeDeadline: Duration = Duration.ofMinutes(5),
    /* Deadline of Cancel and GetExecutionStatus. */
    val unaryDeadline: Duration = Duration.ofSeconds(5),
    /* Largest message the worker accepts from the runner (stdout and stderr travel in events). */
    val maxInboundMessageBytes: Int = 32 * 1024 * 1024,
    val limits: Limits = Limits(),
) {
    data class Limits(
        val compilationTime: Duration = Duration.ofSeconds(10),
        val compilationMemoryBytes: Long = 512L * 1024 * 1024,
        val maxOutputBytes: Long = 1L * 1024 * 1024,
        /* 1 runs the cases one by one, in position order, as the student watches them. */
        val maxParallelTestCases: Int = 1,
    )
}
