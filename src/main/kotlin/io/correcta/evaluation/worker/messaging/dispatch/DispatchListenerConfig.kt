package io.correcta.evaluation.worker.messaging.dispatch

import io.correcta.evaluation.worker.config.RunnerProperties
import java.time.Duration
import org.springframework.amqp.core.AcknowledgeMode
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory
import org.springframework.amqp.rabbit.connection.ConnectionFactory
import org.springframework.boot.autoconfigure.amqp.SimpleRabbitListenerContainerFactoryConfigurer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/*
 * Container factory of DispatchWorkerListener only. The cancel listener keeps
 * Spring Boot's default factory.
 *
 * It starts from the spring.rabbitmq.listener.simple.* settings, then:
 * - MANUAL acks: the listener acks once the run ended (see DispatchWorkerListener).
 * - No retry advice: the stateless retry of spring.rabbitmq.listener.simple.retry
 *   would run a dispatch again in place, without counting the run; the listener
 *   decides about retries itself.
 * - Shutdown waits for running dispatches: up to the Execute deadline plus 30 s.
 *   Give the pod a terminationGracePeriodSeconds above that. A dispatch still
 *   running when the wait ends is redelivered to another worker.
 */
@Configuration
class DispatchListenerConfig {

    @Bean(CONTAINER_FACTORY)
    fun dispatchListenerContainerFactory(
        configurer: SimpleRabbitListenerContainerFactoryConfigurer,
        connectionFactory: ConnectionFactory,
        runnerProperties: RunnerProperties,
    ): SimpleRabbitListenerContainerFactory {
        val factory = SimpleRabbitListenerContainerFactory()

        configurer.configure(factory, connectionFactory)
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL)
        factory.setAdviceChain()
        factory.setContainerCustomizer { container ->
            container.setShutdownTimeout(runnerProperties.executeDeadline.plus(SHUTDOWN_GRACE).toMillis())
        }

        return factory
    }

    companion object {
        const val CONTAINER_FACTORY = "dispatchListenerContainerFactory"
        private val SHUTDOWN_GRACE: Duration = Duration.ofSeconds(30)
    }
}
