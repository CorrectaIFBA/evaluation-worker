package io.correcta.evaluation.worker.messaging.cancel

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.correcta.evaluation.worker.service.EvaluationDispatchService
import org.springframework.amqp.core.Message
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.stereotype.Component

@Component
class CancelDispatchListener(
    val evaluationDispatchService: EvaluationDispatchService,
    val objectMapper: ObjectMapper,
) {

    @RabbitListener(queues = ["#{cancelQueue.name}"])
    fun onCancel(message: Message) {
        val request = objectMapper.readValue<CancelDispatchRequest>(message.body)

        evaluationDispatchService.cancel(request.dispatcherId)
    }
}
