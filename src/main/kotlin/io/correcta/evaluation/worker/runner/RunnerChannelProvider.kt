package io.correcta.evaluation.worker.runner

import io.correcta.evaluation.worker.config.RunnerProperties
import io.grpc.ManagedChannel
import io.grpc.ManagedChannelBuilder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import org.slf4j.Logger
import org.slf4j.LoggerFactory

/* Hands out one gRPC channel per runner, reused across calls. */
interface RunnerChannelProvider : AutoCloseable {

    fun channelFor(target: RunnerTarget): ManagedChannel

    /* Drops the channel of a runner that went away. Calls still open on it finish; it does not wait for them. */
    fun evict(target: RunnerTarget)
}

/* Plaintext channels: the runner serves plaintext gRPC (transport security is a deployment concern). */
class ManagedChannelRunnerChannelProvider(
    private val properties: RunnerProperties,
) : RunnerChannelProvider {

    private val log: Logger = LoggerFactory.getLogger(ManagedChannelRunnerChannelProvider::class.java)
    private val channels = ConcurrentHashMap<String, ManagedChannel>()

    override fun channelFor(target: RunnerTarget): ManagedChannel =
        channels.computeIfAbsent(target.authority) {
            ManagedChannelBuilder.forTarget(it)
                .usePlaintext()
                .maxInboundMessageSize(properties.maxInboundMessageBytes)
                .build()
        }

    /* Called from gRPC callback threads (GrpcRunnerClient), so it must not block: no awaitTermination here. */
    override fun evict(target: RunnerTarget) {
        channels.remove(target.authority)?.shutdown()
    }

    override fun close() {
        channels.values.forEach(::shutdown)
        channels.clear()
    }

    private fun shutdown(channel: ManagedChannel) {
        channel.shutdown()

        if (!channel.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS)) {
            log.warn("gRPC channel {} did not terminate in {}s, forcing it.", channel.authority(), SHUTDOWN_GRACE_SECONDS)

            channel.shutdownNow()
        }
    }

    companion object {
        private const val SHUTDOWN_GRACE_SECONDS = 5L
    }
}
