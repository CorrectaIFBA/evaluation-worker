package io.correcta.evaluation.worker.runner

/*
 * How the worker finds runners (worker.runner.mode, ENV_RUNNER_MODE). Exactly one
 * RunnerDiscovery bean exists per mode. Kubernetes is the deployment target; static
 * only serves development and tests without a cluster.
 *
 * The property values are the lowercase names (kubernetes, static):
 * the @ConditionalOnProperty checks in the discovery classes compare those strings.
 */
enum class RunnerMode {
    /* Runner pods, watched through the Kubernetes API (KubernetesRunnerDiscovery). */
    KUBERNETES,

    /* A fixed list of host:port targets from the environment (StaticRunnerDiscovery). */
    STATIC,
}
