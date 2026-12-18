package io.correcta.evaluation.worker.messaging.dispatch

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.rabbitmq.client.Channel
import io.correcta.evaluation.worker.config.DispatchProperties
import io.correcta.evaluation.worker.config.EvaluationEventsProperties
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.runner.RunnerSelector
import io.correcta.evaluation.worker.service.EvaluationDispatchService
import io.correcta.evaluation.worker.support.FixedDiscovery
import io.correcta.evaluation.worker.support.RecordingEventPublisher
import io.correcta.evaluation.worker.support.Runner
import io.correcta.evaluation.worker.support.ScriptedRunnerClient
import io.correcta.evaluation.worker.support.clock
import io.correcta.evaluation.worker.support.pacedPublisher
import io.correcta.evaluation.worker.support.request
import io.correcta.evaluation.worker.support.runnerProperties
import io.correcta.evaluation.worker.support.target
import io.grpc.Status
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoMoreInteractions
import org.springframework.amqp.core.Message
import org.springframework.amqp.core.MessageProperties
import org.springframework.amqp.rabbit.core.RabbitTemplate

class DispatchWorkerListenerTests {

    /* Records where the listener sends a message instead of talking to a broker. */
    private class RecordingRequeuer : DispatchRequeuer(RabbitTemplate(), DispatchProperties(), EvaluationEventsProperties()) {
        val retried = mutableListOf<Int>()
        val deadLettered = mutableListOf<Int>()

        override fun retryLater(original: Message, attempt: Int) {
            retried += attempt
        }

        override fun deadLetter(original: Message, attempt: Int) {
            deadLettered += attempt
        }
    }

    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val published = RecordingEventPublisher()
    private val client = ScriptedRunnerClient()
    private val discovery = FixedDiscovery(listOf(target("a")))
    private val service = EvaluationDispatchService(
        RunnerSelector(discovery, runnerProperties(), clock),
        client,
        pacedPublisher(published),
        runnerProperties(),
        clock,
    )
    private val requeuer = RecordingRequeuer()
    private val listener = DispatchWorkerListener(service, requeuer, DispatchProperties(maxAttempts = 3), objectMapper)
    private val channel: Channel = mock(Channel::class.java)

    private fun message(attempt: Int? = null, redelivered: Boolean = false, body: ByteArray = objectMapper.writeValueAsBytes(request())): Message {
        val properties = MessageProperties().apply {
            deliveryTag = 7
            this.redelivered = redelivered
            if (attempt != null) setHeader(DispatchMessaging.ATTEMPT_HEADER, attempt)
        }

        return Message(body, properties)
    }

    @Test
    fun `a finished run is acked`() {
        client.scripts["a"] = Runner::completes

        listener.onDispatch(message(), channel)

        verify(channel).basicAck(7, false)
        assertTrue(requeuer.retried.isEmpty())
    }

    @Test
    fun `no free runner goes to the retry queue as the same run`() {
        client.scripts["a"] = Runner.refuses(Status.Code.RESOURCE_EXHAUSTED)

        listener.onDispatch(message(attempt = 2), channel)

        assertEquals(listOf(2), requeuer.retried)
        verify(channel).basicAck(7, false)
    }

    @Test
    fun `a lost run is retried as the next run`() {
        client.scripts["a"] = Runner.breaksAfter(1, Status.Code.UNAVAILABLE)

        listener.onDispatch(message(), channel)

        assertEquals(listOf(2), requeuer.retried)
        verify(channel).basicAck(7, false)
    }

    @Test
    fun `the last lost run fails the dispatch and parks it in the DLQ`() {
        client.scripts["a"] = Runner.breaksAfter(1, Status.Code.UNAVAILABLE)

        listener.onDispatch(message(attempt = 3), channel)

        assertEquals(listOf(3), requeuer.deadLettered)
        val failed = assertIs<EvaluationEvent.ExecutionFailed>(published.events.last())
        assertEquals(2_000_002L, failed.sequenceNumber)
        verify(channel).basicAck(7, false)
    }

    @Test
    fun `a redelivered message counts as a lost run without running it`() {
        listener.onDispatch(message(attempt = 1, redelivered = true), channel)

        assertTrue(client.calls.isEmpty())
        assertEquals(listOf(2), requeuer.retried)
        verify(channel).basicAck(7, false)
    }

    @Test
    fun `a redelivered last run fails above every number that run could have used`() {
        listener.onDispatch(message(attempt = 3, redelivered = true), channel)

        val failed = assertIs<EvaluationEvent.ExecutionFailed>(published.events.single())
        assertEquals(3_000_001L, failed.sequenceNumber)
        assertEquals(listOf(3), requeuer.deadLettered)
    }

    @Test
    fun `a body that is not a dispatch is rejected to the DLQ`() {
        listener.onDispatch(message(body = "nope".toByteArray()), channel)

        verify(channel).basicReject(7, false)
        verifyNoMoreInteractions(channel)
    }

    @Test
    fun `an unexpected failure requeues the message`() {
        client.scripts["a"] = { _, _ -> throw IllegalStateException("boom") }
        // A synchronous throw is a refusal; with no other runner the dispatch waits, and the requeuer fails.
        val failing = object : DispatchRequeuer(RabbitTemplate(), DispatchProperties(), EvaluationEventsProperties()) {
            override fun retryLater(original: Message, attempt: Int) = throw IllegalStateException("broker down")
        }

        DispatchWorkerListener(service, failing, DispatchProperties(), objectMapper).onDispatch(message(), channel)

        verify(channel).basicNack(7, false, true)
    }
}
