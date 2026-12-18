package io.correcta.evaluation.worker.runner.discovery

import io.correcta.evaluation.worker.config.KubernetesProperties
import io.correcta.evaluation.worker.config.RunnerProperties
import io.correcta.evaluation.worker.runner.RunnerTarget
import io.fabric8.kubernetes.api.model.Pod
import io.fabric8.kubernetes.client.KubernetesClient
import io.fabric8.kubernetes.client.informers.ResourceEventHandler
import io.fabric8.kubernetes.client.informers.SharedIndexInformer
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component

/*
 * Watches runner pods through the Kubernetes API (an informer: one list, then a
 * watch, plus a full relist every worker.kubernetes.resync). runners() reads the
 * informer's local cache, so a dispatch never waits on the API server.
 *
 * Pods are addressed one by one, not through a Service: a runner keeps execution
 * state in memory, so Cancel must reach the pod that started the execution.
 *
 * A pod counts only while it is Ready, has an IP and is not being deleted, so a
 * pod that is shutting down stops getting new executions at once.
 *
 * Needs RBAC: get, list, watch on pods in the runner namespace. The informer is
 * started in the constructor and waits for the first list, so a missing permission
 * fails the worker at startup instead of at the first dispatch.
 */
@Component
@ConditionalOnProperty(name = ["worker.runner.mode"], havingValue = "kubernetes", matchIfMissing = true)
class KubernetesRunnerDiscovery(
    kubernetesClient: KubernetesClient,
    private val kubernetesProperties: KubernetesProperties,
    private val runnerProperties: RunnerProperties,
) : RunnerDiscovery {

    private val informer: SharedIndexInformer<Pod> = run {
        val pods = if (kubernetesProperties.namespace.isBlank()) {
            kubernetesClient.pods()
        } else {
            kubernetesClient.pods().inNamespace(kubernetesProperties.namespace)
        }

        pods.withLabels(kubernetesProperties.runnerLabels)
            .inform(LoggingHandler, kubernetesProperties.resync.toMillis())
    }

    override fun runners(): List<RunnerTarget> =
        informer.store.list().mapNotNull { toTarget(it, kubernetesProperties, runnerProperties) }

    @PreDestroy
    fun close() {
        informer.close()
    }

    /* Only logs: runners() reads the cache on every call, so there is nothing to update here. */
    private object LoggingHandler : ResourceEventHandler<Pod> {
        override fun onAdd(pod: Pod) = log.info("Runner pod {} added.", pod.metadata.name)

        override fun onUpdate(old: Pod, new: Pod) {
            if (isReady(old) != isReady(new)) log.info("Runner pod {} is {}.", new.metadata.name, if (isReady(new)) "ready" else "not ready")
        }

        override fun onDelete(pod: Pod, deletedFinalStateUnknown: Boolean) = log.info("Runner pod {} deleted.", pod.metadata.name)
    }

    companion object {
        private val log = LoggerFactory.getLogger(KubernetesRunnerDiscovery::class.java)

        /* The target of a pod that can take executions now, or null. */
        fun toTarget(pod: Pod, kubernetesProperties: KubernetesProperties, runnerProperties: RunnerProperties): RunnerTarget? {
            if (!isReady(pod)) return null

            val ip = pod.status?.podIP?.takeIf { it.isNotBlank() } ?: return null
            val port = pod.spec?.containers.orEmpty()
                .flatMap { it.ports.orEmpty() }
                .firstOrNull { it.name == kubernetesProperties.runnerPortName }
                ?.containerPort
                ?: runnerProperties.port
            val slots = pod.metadata?.annotations?.get(kubernetesProperties.runnerSlotsAnnotation)
                ?.toIntOrNull()
                ?.takeIf { it > 0 }
                ?: runnerProperties.defaultSlots

            return RunnerTarget(name = pod.metadata.name, host = ip, port = port, slots = slots)
        }

        fun isReady(pod: Pod): Boolean =
            pod.metadata?.deletionTimestamp == null &&
                pod.status?.conditions.orEmpty().any { it.type == "Ready" && it.status == "True" }
    }
}
