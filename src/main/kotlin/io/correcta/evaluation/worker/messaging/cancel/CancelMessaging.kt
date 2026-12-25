package io.correcta.evaluation.worker.messaging.cancel

import org.springframework.amqp.core.AnonymousQueue
import org.springframework.amqp.core.Binding
import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.FanoutExchange
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/*
 * Cancel requests from evaluation-orchestrator. The exchange fans out, and each
 * worker instance reads its own exclusive, auto-deleted queue, so the instance
 * that holds the runner's stream always gets the request.
 * evaluation-orchestrator declares the same exchange (CancelMessaging); keep both identical.
 */
object CancelMessaging {
    const val EXCHANGE = "correcta.evaluations.cancel"
}

@Configuration
class CancelMessagingConfig {

    @Bean
    fun cancelExchange(): FanoutExchange = FanoutExchange(CancelMessaging.EXCHANGE, true, false)

    /*
     * AnonymousQueue sets x-queue-master-locator, a deprecated argument that RabbitMQ 4.4 refuses by
     * default (it closes the connection). null removes it.
     */
    @Bean
    fun cancelQueue(): AnonymousQueue = AnonymousQueue().apply { setLeaderLocator(null) }

    @Bean
    fun cancelBinding(cancelQueue: AnonymousQueue, cancelExchange: FanoutExchange): Binding =
        BindingBuilder.bind(cancelQueue).to(cancelExchange)
}

data class CancelDispatchRequest(val dispatcherId: String)
