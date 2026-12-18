package io.correcta.evaluation.worker.config

import java.time.Duration
import org.springframework.boot.context.properties.ConfigurationProperties

/*
 * Where the worker looks for evaluation-testcase-runner pods (worker.runner.mode=kubernetes).
 * The cluster connection itself (in-cluster service account or ~/.kube/config)
 * is auto-detected by the fabric8 client.
 */
@ConfigurationProperties("worker.kubernetes")
data class KubernetesProperties(
    /* API server URL. Empty auto-detects the cluster; set it to skip auto-detection (for example in tests). */
    val masterUrl: String = "",
    /* Namespace of the runner pods. Empty uses the client's namespace (the pod's own when in-cluster). */
    val namespace: String = "",
    /* Labels that select the runner pods. */
    val runnerLabels: Map<String, String> = mapOf("app.kubernetes.io/name" to "correcta-evaluation-testcase-runner"),
    /* Name of the runner container port that serves gRPC. Falls back to worker.runner.port when missing. */
    val runnerPortName: String = "grpc",
    /* Pod annotation holding the runner's slots. Falls back to worker.runner.default-slots when missing. */
    val runnerSlotsAnnotation: String = "correcta.io/runner-slots",
    /* Full relist of the runner pods, on top of the watch. Repairs a cache that missed an event. */
    val resync: Duration = Duration.ofMinutes(5),
)
