package io.correcta.evaluation.worker.runner

/*
 * One runner instance, addressed directly (pod IP, container IP or published port).
 * slots is how many executions the worker sends to it at once; the runner itself
 * refuses more than RUNNER_MAX_EXECUTIONS with RESOURCE_EXHAUSTED.
 */
data class RunnerTarget(
    val name: String,
    val host: String,
    val port: Int,
    val slots: Int,
) {
    val authority: String get() = "$host:$port"
}
