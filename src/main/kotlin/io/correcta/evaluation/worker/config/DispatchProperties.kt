package io.correcta.evaluation.worker.config

import java.time.Duration
import org.springframework.boot.context.properties.ConfigurationProperties

/* What the worker does with a dispatch it could not finish (see DispatchWorkerListener). */
@ConfigurationProperties("worker.dispatch")
data class DispatchProperties(
    /*
     * Runs of one dispatch before the worker gives up and publishes EXECUTION_FAILED.
     * A run counts when its runner stream was lost, or when the worker that held it
     * died (the broker redelivers it). Waiting for a free runner does not count.
     */
    val maxAttempts: Int = 3,
    /*
     * How long a dispatch waits in the retry queue before it is delivered again,
     * after a lost run or when every runner was busy. One value for both: the retry
     * queue expires messages in order, so a longer delay at its head would hold back
     * shorter ones behind it.
     */
    val retryDelay: Duration = Duration.ofSeconds(2),
)
