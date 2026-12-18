package io.correcta.evaluation.worker.messaging.events

import io.correcta.evaluation.worker.messaging.dispatch.models.EvaluationType
import io.correcta.evaluation.worker.messaging.events.models.EvaluationEvent
import io.correcta.evaluation.worker.messaging.events.models.TestCaseExecutionResult
import io.correcta.evaluation.worker.messaging.events.models.TestCaseTerminationReason
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.springframework.amqp.core.MessageDeliveryMode
import org.springframework.amqp.core.MessageProperties
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.ActiveProfiles

@SpringBootTest
@ActiveProfiles("test")
class EvaluationEventSerializationTests {

    @Autowired
    lateinit var publisher: RabbitEvaluationEventPublisher

    @Test
    fun `serializes the subtype name and an ISO timestamp`() {
        val event = EvaluationEvent.TestCaseCompleted(
            dispatcherId = "d1",
            dispatchingType = EvaluationType.PARTIAL,
            sequenceNumber = 4,
            occurredAt = Instant.parse("2026-11-07T10:00:00Z"),
            testcaseId = "t1",
            result = TestCaseExecutionResult(
                exitCode = 0,
                stdout = "3\n",
                stderr = "",
                executionTimeMs = 12,
                memoryUsageBytes = 1024,
                terminationReason = TestCaseTerminationReason.NORMAL,
                signalNumber = null,
                outputMatched = true,
            ),
        )

        val message = publisher.toMessage(event)
        val json = String(message.body)

        assertEquals(MessageProperties.CONTENT_TYPE_JSON, message.messageProperties.contentType)
        assertEquals(MessageDeliveryMode.PERSISTENT, message.messageProperties.deliveryMode)
        assertEquals("d1:4", message.messageProperties.messageId)

        assertContains(json, "\"type\":\"TEST_CASE_COMPLETED\"")
        assertContains(json, "\"occurredAt\":\"2026-11-07T10:00:00Z\"")
        assertContains(json, "\"terminationReason\":\"NORMAL\"")
    }

    @Test
    fun `ignores line endings and trailing whitespace when comparing output`() {
        assertTrue(EvaluationEventMapper.outputMatches("1 2 \r\n3\n\n", "1 2\n3"))
        assertFalse(EvaluationEventMapper.outputMatches("1 2\n4", "1 2\n3"))
    }
}
