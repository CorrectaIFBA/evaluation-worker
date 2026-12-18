package io.correcta.evaluation.worker.runner.mock

import java.time.Duration

/* Settings of the test-only fake runner: no gRPC, no compiler, no sandbox. */
data class MockRunnerProperties(
    /* How each fake execution ends. */
    val outcome: Outcome = Outcome.PASS,
    /* Time between two fake events. */
    val eventDelay: Duration = Duration.ofMillis(200),
    /* Executions the fake runner takes at once. */
    val slots: Int = 4,
) {
    enum class Outcome {
        /* Compiles; every test case exits 0 and prints its expected output. */
        PASS,

        /* Compiles; every test case exits 0 and prints something other than the expected output. */
        FAIL,

        /* Compilation fails; no test case runs. */
        COMPILE_ERROR,

        /* The runner reports EXECUTION_FAILED after compiling. */
        RUNNER_ERROR,

        /* One of the four above, picked per execution. */
        RANDOM,
    }
}
