package io.correcta.evaluation.worker.config

import io.fabric8.kubernetes.client.Config
import io.fabric8.kubernetes.client.ConfigBuilder
import io.fabric8.kubernetes.client.KubernetesClient
import io.fabric8.kubernetes.client.KubernetesClientBuilder
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/*
 * The client does not connect when built: the first API call does.
 * Only built in kubernetes mode, so the other modes never read ~/.kube/config.
 */
@Configuration
@ConditionalOnProperty(name = ["worker.runner.mode"], havingValue = "kubernetes", matchIfMissing = true)
class KubernetesConfig {

    @Bean(destroyMethod = "close")
    fun kubernetesClient(properties: KubernetesProperties): KubernetesClient {
        val base = if (properties.masterUrl.isBlank()) Config.autoConfigure(null) else Config.empty()
        val config = ConfigBuilder(base)
            .apply { if (properties.masterUrl.isNotBlank()) withMasterUrl(properties.masterUrl) }
            .apply { if (properties.namespace.isNotBlank()) withNamespace(properties.namespace) }
            .build()

        return KubernetesClientBuilder().withConfig(config).build()
    }
}
