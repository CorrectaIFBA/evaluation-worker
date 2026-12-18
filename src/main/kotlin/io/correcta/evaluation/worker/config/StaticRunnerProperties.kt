package io.correcta.evaluation.worker.config

import org.springframework.boot.context.properties.ConfigurationProperties

/* Fixed runner list (worker.runner.mode=static). */
@ConfigurationProperties("worker.static")
data class StaticRunnerProperties(
    /* Comma list of host:port or host:port@slots. */
    val targets: String = "localhost:50051",
)
