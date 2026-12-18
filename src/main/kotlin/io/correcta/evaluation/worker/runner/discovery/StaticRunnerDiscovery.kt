package io.correcta.evaluation.worker.runner.discovery

import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.config.StaticRunnerProperties
import io.correcta.evaluation.worker.runner.RunnerTarget
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component

/*
 * A fixed list of runners, for a runner started by hand (bun run start) or any
 * setup where addresses do not change. Nothing checks them in the background:
 * a target that answers UNAVAILABLE is left out for worker.runner.unavailable-cooldown
 * (RunnerSelector), then tried again.
 */
@Component
@ConditionalOnProperty(name = ["worker.runner.mode"], havingValue = "static")
class StaticRunnerDiscovery(
    staticProperties: StaticRunnerProperties,
    runnerProperties: RunnerProperties,
) : RunnerDiscovery {

    private val targets: List<RunnerTarget> = parse(staticProperties.targets, runnerProperties.defaultSlots)

    override fun runners(): List<RunnerTarget> = targets

    companion object {

        /*
         * "host:port@slots,host:port" (slots optional). Invalid entries fail the
         * startup: a typo here would otherwise leave the worker with no runner.
         */
        fun parse(targets: String, defaultSlots: Int): List<RunnerTarget> =
            targets.split(",")
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .map { entry ->
                    val (address, slotsText) = entry.split("@", limit = 2).let { it[0] to it.getOrNull(1) }
                    val host = address.substringBeforeLast(":", "")
                    val port = address.substringAfterLast(":").toIntOrNull()
                    val slots = slotsText?.toIntOrNull() ?: defaultSlots.takeIf { slotsText == null }

                    require(host.isNotBlank() && port != null && port in 1..65535 && slots != null && slots > 0) {
                        "Invalid runner target '$entry' in worker.static.targets: expected host:port or host:port@slots."
                    }

                    RunnerTarget(name = address, host = host, port = port, slots = slots)
                }
                .also { require(it.isNotEmpty()) { "worker.static.targets is empty." } }
    }
}
