package io.correcta.evaluation.worker.config

import io.correcta.evaluation.worker.runner.ManagedChannelRunnerChannelProvider
import io.correcta.evaluation.worker.runner.RunnerChannelProvider
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class RunnerGrpcConfig {

    /* Channels are closed on shutdown, see ManagedChannelRunnerChannelProvider.close. */
    @Bean
    fun runnerChannelProvider(properties: RunnerProperties): RunnerChannelProvider =
        ManagedChannelRunnerChannelProvider(properties)
}
