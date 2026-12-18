package io.correcta.evaluation.worker.runner.discovery

import io.correcta.evaluation.worker.config.KubernetesProperties
import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.runner.RunnerTarget
import io.fabric8.kubernetes.api.model.Pod
import io.fabric8.kubernetes.api.model.PodBuilder
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class RunnerDiscoveryTests {

    private val runnerProperties = RunnerProperties(port = 50051, defaultSlots = 4)

    // === static ===

    @Test
    fun `static targets parse host, port and optional slots`() {
        assertEquals(
            listOf(RunnerTarget("localhost:50051", "localhost", 50051, 4), RunnerTarget("10.0.0.2:6000", "10.0.0.2", 6000, 2)),
            StaticRunnerDiscovery.parse(" localhost:50051 , 10.0.0.2:6000@2 ", defaultSlots = 4),
        )
    }

    @Test
    fun `static targets refuse typos instead of starting without runners`() {
        listOf("localhost", "localhost:abc", "localhost:50051@0", "localhost:50051@x", ":50051", "").forEach { bad ->
            assertFailsWith<IllegalArgumentException>(bad) { StaticRunnerDiscovery.parse(bad, defaultSlots = 4) }
        }
    }

    // === kubernetes ===

    private val kubernetesProperties = KubernetesProperties()

    private fun pod(ready: Boolean = true, ip: String? = "10.1.0.5", deleting: Boolean = false, annotations: Map<String, String> = emptyMap()): Pod =
        PodBuilder()
            .withNewMetadata()
            .withName("runner-0")
            .withAnnotations<String, String>(annotations)
            .apply { if (deleting) withDeletionTimestamp("2026-12-13T10:00:00Z") }
            .endMetadata()
            .withNewSpec()
            .addNewContainer().withName("runner").addNewPort().withName("grpc").withContainerPort(6000).endPort().endContainer()
            .endSpec()
            .withNewStatus()
            .withPodIP(ip)
            .addNewCondition().withType("Ready").withStatus(if (ready) "True" else "False").endCondition()
            .endStatus()
            .build()

    @Test
    fun `a ready pod is addressed by IP and named port, with slots from its annotation`() {
        val target = KubernetesRunnerDiscovery.toTarget(
            pod(annotations = mapOf("correcta.io/runner-slots" to "8")),
            kubernetesProperties,
            runnerProperties,
        )

        assertEquals(RunnerTarget("runner-0", "10.1.0.5", 6000, 8), target)
    }

    @Test
    fun `a pod that is not ready, has no IP or is being deleted is left out`() {
        assertNull(KubernetesRunnerDiscovery.toTarget(pod(ready = false), kubernetesProperties, runnerProperties))
        assertNull(KubernetesRunnerDiscovery.toTarget(pod(ip = null), kubernetesProperties, runnerProperties))
        assertNull(KubernetesRunnerDiscovery.toTarget(pod(deleting = true), kubernetesProperties, runnerProperties))
    }
}
