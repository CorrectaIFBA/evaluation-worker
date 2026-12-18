package io.correcta.evaluation.worker.runner

import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.runner.discovery.RunnerDiscovery
import java.time.Clock
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import org.springframework.stereotype.Component

/*
 * Picks the runners to try for one dispatch, in order, from the RunnerDiscovery of
 * the active mode.
 *
 * The counts here are this worker's own: other worker replicas send to the same
 * runners and this class does not see them. That is fine, because the runner is the
 * one that says no (RESOURCE_EXHAUSTED when RUNNER_MAX_EXECUTIONS are running); the
 * caller then tries the next candidate. The local counts only spread the load and
 * skip runners this worker alone already fills.
 */
@Component
class RunnerSelector(
    private val discovery: RunnerDiscovery,
    private val properties: RunnerProperties,
    private val clock: Clock,
) {

    /* Executions this worker runs on each runner, by authority. */
    private val inFlight = ConcurrentHashMap<String, Int>()

    /* Runners that answered UNAVAILABLE, and until when they are skipped. */
    private val coolingDown = ConcurrentHashMap<String, Instant>()

    /*
     * Runners to try, least loaded first (by this worker's share of their slots).
     * Shuffled before sorting, so equal loads are spread instead of always hitting the first runner.
     */
    fun candidates(): List<RunnerTarget> {
        val now = clock.instant()

        coolingDown.entries.removeIf { !it.value.isAfter(now) }

        return discovery.runners()
            .filter { !coolingDown.containsKey(it.authority) }
            .shuffled()
            .sortedBy { (inFlight[it.authority] ?: 0).toDouble() / it.slots }
    }

    /* Reserves one of the target's slots for this worker; false when this worker already fills them all. */
    fun tryAcquire(target: RunnerTarget): Boolean {
        var acquired = false

        inFlight.compute(target.authority) { _, count ->
            val current = count ?: 0

            acquired = current < target.slots
            if (acquired) current + 1 else current
        }

        return acquired
    }

    fun release(target: RunnerTarget) {
        inFlight.computeIfPresent(target.authority) { _, count -> (count - 1).takeIf { it > 0 } }
    }

    /* Leaves the target out of candidates() for worker.runner.unavailable-cooldown. */
    fun markUnavailable(target: RunnerTarget) {
        coolingDown[target.authority] = clock.instant().plus(properties.unavailableCooldown)
    }
}
