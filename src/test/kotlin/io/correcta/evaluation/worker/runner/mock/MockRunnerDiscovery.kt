package io.correcta.evaluation.worker.runner.mock

import io.correcta.evaluation.worker.runner.RunnerTarget
import io.correcta.evaluation.worker.runner.discovery.RunnerDiscovery

/* One fake runner. Its address is never dialed: MockRunnerClient answers in process. */
class MockRunnerDiscovery(properties: MockRunnerProperties) : RunnerDiscovery {

    private val targets = listOf(RunnerTarget(name = "mock", host = "mock", port = 0, slots = properties.slots))

    override fun runners(): List<RunnerTarget> = targets
}
